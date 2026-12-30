package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	Name, URL, Key, Dashboard, Auth string
	target                          *url.URL
}
type pool struct {
	sites      []site
	generation int
}
type relay struct {
	recent        []sample
	codex, claude pool
	mu            sync.Mutex
	failures      map[string]string
	days          map[string]map[string]counts
	dirty         bool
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
	settings := struct {
		Listen string
		Codex  []site `json:"codex_upstreams"`
		Legacy []site `json:"upstreams"`
		Claude []site `json:"claude_upstreams"`
	}{Listen: "127.0.0.1:17891"}
	if json.Unmarshal(config, &settings) != nil {
		log.Fatal("请检查 config.json")
	}
	if settings.Codex == nil {
		settings.Codex = settings.Legacy
	}
	if len(settings.Codex)+len(settings.Claude) == 0 {
		log.Fatal("请检查 config.json")
	}
	app := &relay{codex: pool{sites: settings.Codex}, claude: pool{sites: settings.Claude}, failures: map[string]string{}, days: map[string]map[string]counts{}}
	host, _, err := net.SplitHostPort(settings.Listen)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		log.Fatal("仅支持本机回环地址")
	}
	seen := map[string]bool{}
	for _, group := range []*pool{&app.codex, &app.claude} {
		for index := range group.sites {
			node := &group.sites[index]
			node.Auth = strings.ToLower(node.Auth)
			if node.Auth == "" {
				node.Auth = "bearer"
				if group == &app.claude {
					node.Auth = "x-api-key"
				}
			}
			if node.Auth != "bearer" && node.Auth != "x-api-key" {
				log.Fatal("auth 仅支持 bearer 或 x-api-key")
			}
			if seen[node.Name] || node.Name == "" || node.Key == "" {
				log.Fatal("站名应唯一，名称和 Key 不能为空")
			}
			seen[node.Name] = true
			node.target = parseURL(node.URL)
			if node.Dashboard != "" {
				parseURL(node.Dashboard)
			}
		}
	}
	data, err := os.ReadFile("stats.json")
	if err == nil {
		var saved history
		if json.Unmarshal(data, &saved) == nil && saved.Days != nil {
			app.days, app.recent = saved.Days, saved.Recent
		} else if json.Unmarshal(data, &app.days) != nil || app.days == nil {
			log.Fatal("stats.json 无效")
		}
	} else if !os.IsNotExist(err) {
		log.Fatal(err)
	}
	server := &http.Server{Addr: settings.Listen, Handler: app, ReadHeaderTimeout: 10 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		log.Print("http://" + settings.Listen + "/dashboard")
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
	start := time.Now()
	if req.URL.Path == "/dashboard" {
		app.dashboard(writer, req)
		return
	}
	messages := strings.TrimSuffix(req.URL.Path, "/") == "/v1/messages"
	claude := messages || strings.HasPrefix(req.URL.Path, "/v1/messages/")
	group := &app.codex
	if claude {
		group = &app.claude
	}
	authorized := req.Header.Get("Authorization") != "" || (claude && req.Header.Get("X-Api-Key") != "")
	if !strings.HasPrefix(req.URL.Path, "/v1/") || !authorized || req.Header.Get("Origin") != "" {
		http.Error(writer, "local API only", 403)
		return
	}
	if len(group.sites) == 0 {
		http.Error(writer, "upstream pool not configured", 404)
		return
	}
	app.mu.Lock()
	version := group.generation
	node := group.sites[version%len(group.sites)]
	app.mu.Unlock()
	day := start.Format(time.DateOnly)
	result := sample{At: start.Format(time.DateTime), Name: node.Name, Status: "连接失败"}
	finished := false
	defer func() {
		result.Total = elapsed(start)
		if req.Context().Err() != nil {
			result.Status = "已取消"
		} else if !finished {
			result.Status = "传输中断"
		}
		app.complete(day, result)
	}()
	app.record(day, node.Name, counts{Requests: 1})
	fail := func(reason string, rotate bool) {
		app.mu.Lock()
		defer app.mu.Unlock()
		app.failures[node.Name] = time.Now().Format(time.DateTime) + " · " + reason
		if rotate && group.generation == version {
			group.generation++
		}
	}
	proxy := httputil.ReverseProxy{Transport: transport, FlushInterval: -1,
		Rewrite: func(pair *httputil.ProxyRequest) {
			pair.Out.URL.Path = strings.TrimPrefix(pair.Out.URL.Path, "/v1")
			pair.Out.URL.RawPath = strings.TrimPrefix(pair.Out.URL.RawPath, "/v1")
			pair.SetURL(node.target)
			pair.Out.Header.Del("Authorization")
			pair.Out.Header.Del("X-Api-Key")
			if node.Auth == "x-api-key" {
				pair.Out.Header.Set("X-Api-Key", node.Key)
			} else {
				pair.Out.Header.Set("Authorization", "Bearer "+node.Key)
			}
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
			result.Status = "成功"
			if code < 200 || code >= 300 {
				result.Status = fmt.Sprintf("HTTP %d", code)
			}
			if code >= 400 {
				rotate := code == 401 || code == 403 || code == 429 || code == 502 || code == 503 || code == 504
				rotate = rotate || claude && (code == 500 || code == 529)
				fail(resp.Status, rotate)
				if claude && rotate && len(group.sites) > 1 {
					resp.Header.Del("Retry-After")
					resp.Header.Del("X-Should-Retry")
				}
				if (!claude && code == 429) || (claude && code == 403 && len(group.sites) > 1) {
					resp.StatusCode = 503
					resp.Status = "503 Service Unavailable"
					resp.Header.Del("Retry-After")
				}
			} else if code == 200 && (strings.HasPrefix(req.URL.Path, "/v1/responses") || messages) {
				if encoding := resp.Header.Get("Content-Encoding"); encoding != "" && !strings.EqualFold(encoding, "identity") {
					return nil
				}
				if strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
					result.Status = "流中断"
				}
				resp.Body = &meter{ReadCloser: resp.Body, claude: claude, fail: fail, start: start, result: &result,
					ctx:    req.Context(),
					stream: strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream"), submit: func(total counts) { app.record(day, node.Name, total) }}
			}
			return nil
		}}
	proxy.ServeHTTP(writer, req)
	finished = true
}
