package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

type site struct {
	Name, URL, Key, Dashboard string
	target                    *url.URL
}
type relay struct {
	Listen     string
	Upstreams  []site
	mu         sync.Mutex
	generation int
	failures   map[string]string
	days       map[string]map[string]counts
	dirty      bool
}

func parseURL(raw string) *url.URL {
	target, err := url.Parse(raw)
	if err != nil || target.Hostname() == "" || target.User != nil || (target.Scheme != "https" && target.Scheme != "http") {
		log.Fatal("无效站点 URL")
	}
	return target
}
func main() {
	config, err := os.ReadFile("config.json")
	if err != nil {
		log.Fatal(err)
	}
	app := &relay{Listen: "127.0.0.1:8080", failures: map[string]string{}, days: map[string]map[string]counts{}}
	if json.Unmarshal(config, app) != nil || len(app.Upstreams) == 0 {
		log.Fatal("请检查 config.json")
	}
	host, _, err := net.SplitHostPort(app.Listen)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		log.Fatal("仅支持本机回环地址")
	}
	seen := map[string]bool{}
	for index := range app.Upstreams {
		node := &app.Upstreams[index]
		if seen[node.Name] || node.Name == "" || node.Key == "" {
			log.Fatal("站名应唯一，名称和 Key 不能为空")
		}
		seen[node.Name] = true
		node.target = parseURL(node.URL)
		if node.Dashboard != "" {
			parseURL(node.Dashboard)
		}
	}
	data, err := os.ReadFile("stats.json")
	if err == nil {
		if json.Unmarshal(data, &app.days) != nil || app.days == nil {
			log.Fatal("stats.json 无效")
		}
	} else if !os.IsNotExist(err) {
		log.Fatal(err)
	}
	server := &http.Server{Addr: app.Listen, Handler: app, ReadHeaderTimeout: 10 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		log.Print("http://" + app.Listen + "/dashboard")
		if err := server.ListenAndServe(); err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	ticker := time.NewTicker(5 * time.Second)
	for {
		select {
		case <-ticker.C:
			app.save()
		case <-ctx.Done():
			deadline, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			server.Shutdown(deadline)
			app.save()
			return
		}
	}
}

var transport = func() *http.Transport {
	client := http.DefaultTransport.(*http.Transport).Clone()
	client.ResponseHeaderTimeout = 5 * time.Minute
	return client
}()

func (app *relay) ServeHTTP(writer http.ResponseWriter, req *http.Request) {
	if req.URL.Path == "/dashboard" {
		app.dashboard(writer, req)
		return
	}
	if !strings.HasPrefix(req.URL.Path, "/v1/") || req.Header.Get("Authorization") == "" || req.Header.Get("Origin") != "" {
		http.Error(writer, "local API only", 403)
		return
	}
	app.mu.Lock()
	version := app.generation
	node := app.Upstreams[version%len(app.Upstreams)]
	app.mu.Unlock()
	day := time.Now().Format(time.DateOnly)
	app.record(day, node.Name, counts{Requests: 1})
	fail := func(reason string, rotate bool) {
		app.mu.Lock()
		defer app.mu.Unlock()
		app.failures[node.Name] = time.Now().Format(time.DateTime) + " · " + reason
		if rotate && app.generation == version {
			app.generation++
		}
	}
	proxy := httputil.ReverseProxy{Transport: transport, FlushInterval: -1,
		Rewrite: func(pair *httputil.ProxyRequest) {
			pair.Out.URL.Path = strings.TrimPrefix(pair.Out.URL.Path, "/v1")
			pair.Out.URL.RawPath = strings.TrimPrefix(pair.Out.URL.RawPath, "/v1")
			pair.SetURL(node.target)
			pair.Out.Header.Set("Authorization", "Bearer "+node.Key)
			pair.Out.Header.Set("Accept-Encoding", "identity")
		},
		ErrorHandler: func(out http.ResponseWriter, request *http.Request, err error) {
			if errors.Is(err, context.Canceled) || req.Context().Err() != nil {
				return
			}
			reason := "连接失败"
			var network net.Error
			if errors.As(err, &network) && network.Timeout() {
				reason = "上游超时"
			}
			fail(reason, true)
			http.Error(out, reason, 503)
		},
		ModifyResponse: func(resp *http.Response) error {
			code := resp.StatusCode
			if code >= 400 {
				rotate := code == 401 || code == 403 || code == 429 || code == 502 || code == 503 || code == 504
				fail(resp.Status, rotate)
				if code == 429 {
					resp.StatusCode = 503
					resp.Status = "503 Service Unavailable"
					resp.Header.Del("Retry-After")
				}
			} else if code == 200 && strings.HasPrefix(req.URL.Path, "/v1/responses") {
				resp.Body = &meter{ReadCloser: resp.Body, stream: strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream"), submit: func(total counts) { app.record(day, node.Name, total) }}
			}
			return nil
		}}
	proxy.ServeHTTP(writer, req)
}
