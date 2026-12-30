package main

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"html/template"
	"io"
	"log"
	"net/http"
	"os"
	"time"
)

type counts struct{ Requests, Reports, Input, Output, Read, Write, Measured, Reads, Writes int64 }

func (total *counts) add(part counts) {
	total.Requests += part.Requests
	total.Reports += part.Reports
	total.Input += part.Input
	total.Output += part.Output
	total.Read += part.Read
	total.Write += part.Write
	total.Measured += part.Measured
	total.Reads += part.Reads
	total.Writes += part.Writes
}
func (total counts) Rate() string {
	if total.Measured == 0 {
		return "—"
	}
	return fmt.Sprintf("%.1f%%", 100*float64(total.Read)/float64(total.Measured))
}
func (app *relay) record(day, name string, part counts) {
	app.mu.Lock()
	defer app.mu.Unlock()
	if app.days[day] == nil {
		app.days[day] = map[string]counts{}
	}
	total := app.days[day][name]
	total.add(part)
	app.days[day][name] = total
	app.dirty = true
}
func (app *relay) save() {
	app.mu.Lock()
	if !app.dirty {
		app.mu.Unlock()
		return
	}
	data, err := json.Marshal(app.days)
	app.dirty = false
	app.mu.Unlock()
	if err == nil {
		err = os.WriteFile("stats.json.tmp", data, 0600)
	}
	if err == nil {
		err = os.Rename("stats.json.tmp", "stats.json")
	}
	if err != nil {
		log.Print(err)
		app.mu.Lock()
		app.dirty = true
		app.mu.Unlock()
	}
}

type meter struct {
	io.ReadCloser
	stream, skip, done bool
	pending            []byte
	submit             func(counts)
}

func (reader *meter) Read(buffer []byte) (int, error) {
	size, err := reader.ReadCloser.Read(buffer)
	chunk := buffer[:size]
	for len(chunk) > 0 && !reader.done {
		part, rest, end := chunk, []byte(nil), false
		if reader.stream {
			part, rest, end = bytes.Cut(chunk, []byte("\n"))
		}
		if len(reader.pending)+len(part) > 16<<20 {
			reader.skip = true
		}
		if !reader.skip {
			reader.pending = append(reader.pending, part...)
		}
		if end {
			reader.finish()
		}
		chunk = rest
	}
	if err == io.EOF && !reader.done {
		reader.finish()
	}
	return size, err
}
func (reader *meter) finish() {
	data := reader.pending
	reader.pending = nil
	if reader.skip {
		reader.skip = false
		return
	}
	if reader.stream {
		if !bytes.HasPrefix(data, []byte("data:")) || !bytes.Contains(data, []byte("response.completed")) {
			return
		}
		data = data[5:]
	}
	type usage struct {
		Input   int64  `json:"input_tokens"`
		Output  int64  `json:"output_tokens"`
		Created *int64 `json:"cache_creation_input_tokens"`
		Details struct {
			Read  *int64 `json:"cached_tokens"`
			Write *int64 `json:"cache_write_tokens"`
		} `json:"input_tokens_details"`
	}
	var event struct {
		Type     string
		Usage    *usage
		Response struct{ Usage *usage }
	}
	if json.Unmarshal(data, &event) != nil {
		return
	}
	info := event.Usage
	if reader.stream {
		if event.Type != "response.completed" {
			return
		}
		info = event.Response.Usage
	}
	if info == nil {
		return
	}
	total := counts{Reports: 1, Input: info.Input, Output: info.Output}
	if info.Details.Read != nil {
		total.Reads = 1
		total.Read = *info.Details.Read
		total.Measured = info.Input
	}
	write := info.Details.Write
	if write == nil {
		write = info.Created
	}
	if write != nil {
		total.Writes = 1
		total.Write = *write
	}
	reader.done = true
	reader.submit(total)
}

//go:embed dashboard.html
var markup string
var page = template.Must(template.New("dashboard").Parse(markup))

func (app *relay) dashboard(writer http.ResponseWriter, req *http.Request) {
	now := time.Now()
	period := req.URL.Query().Get("period")
	since := now.Format(time.DateOnly)
	switch period {
	case "week":
		since = now.AddDate(0, 0, -6).Format(time.DateOnly)
	case "all":
		since = ""
	default:
		period = "today"
	}
	type row struct {
		Name, Link, Failure string
		Current             bool
		counts
	}
	rows := []row{}
	app.mu.Lock()
	for index, node := range app.Upstreams {
		item := row{Name: node.Name, Link: node.Dashboard, Failure: app.failures[node.Name], Current: index == app.generation%len(app.Upstreams)}
		for day, stats := range app.days {
			if day >= since {
				item.add(stats[node.Name])
			}
		}
		rows = append(rows, item)
	}
	app.mu.Unlock()
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := page.Execute(writer, map[string]any{"Rows": rows, "Period": period, "Time": now.Format(time.TimeOnly)}); err != nil {
		log.Print(err)
	}
}
