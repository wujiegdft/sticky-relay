package main

import (
	"bytes"
	"context"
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
	ctx                context.Context
	claude             bool
	usage              *claudeUsage
	fail               func(string, bool)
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
	if err != nil && reader.claude && reader.stream && !reader.done && reader.ctx.Err() == nil {
		reader.done = true
		reader.fail("Claude · SSE 提前中断", true)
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
		if !bytes.HasPrefix(data, []byte("data:")) {
			return
		}
		data = data[5:]
	}
	if reader.claude {
		reader.anthropic(data)
		return
	}
	if reader.stream && !bytes.Contains(data, []byte("response.completed")) {
		return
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

type claudeUsage struct {
	Input  int64  `json:"input_tokens"`
	Output int64  `json:"output_tokens"`
	Read   *int64 `json:"cache_read_input_tokens"`
	Write  *int64 `json:"cache_creation_input_tokens"`
}

func (reader *meter) anthropic(data []byte) {
	if reader.stream && !bytes.Contains(data, []byte(`"message_start"`)) && !bytes.Contains(data, []byte(`"message_delta"`)) && !bytes.Contains(data, []byte(`"message_stop"`)) && !bytes.Contains(data, []byte(`"error"`)) {
		return
	}
	var event struct {
		Type    string
		Message struct{ Usage *claudeUsage }
		Usage   json.RawMessage
		Error   struct{ Type string }
	}
	if json.Unmarshal(data, &event) != nil {
		return
	}
	switch event.Type {
	case "error":
		reader.done = true
		switch event.Error.Type {
		case "overloaded_error", "api_error", "rate_limit_error", "authentication_error", "permission_error":
			reader.fail("Claude · "+event.Error.Type, true)
		default:
			reader.fail("Claude · "+event.Error.Type, false)
		}
		return
	case "message_start":
		reader.usage = event.Message.Usage
		return
	case "message_delta", "message", "":
		if json.Unmarshal(event.Usage, &reader.usage) != nil || reader.stream {
			return
		}
	case "message_stop":
		reader.done = true
	default:
		return
	}
	info := reader.usage
	if info == nil {
		return
	}
	total := counts{Reports: 1, Input: info.Input, Output: info.Output}
	if info.Write != nil {
		total.Writes = 1
		total.Write = *info.Write
		total.Input += total.Write
	}
	if info.Read != nil {
		total.Reads = 1
		total.Read = *info.Read
		total.Input += total.Read
		total.Measured = total.Input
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
	type section struct {
		Title string
		Rows  []row
	}
	var groups []section
	app.mu.Lock()
	for _, group := range []*pool{&app.codex, &app.claude} {
		if len(group.sites) == 0 {
			continue
		}
		block := section{Title: "Codex"}
		if group == &app.claude {
			block.Title = "Claude Code"
		}
		for index, node := range group.sites {
			item := row{Name: node.Name, Link: node.Dashboard, Failure: app.failures[node.Name], Current: index == group.generation%len(group.sites)}
			for day, stats := range app.days {
				if day >= since {
					item.add(stats[node.Name])
				}
			}
			block.Rows = append(block.Rows, item)
		}
		groups = append(groups, block)
	}
	app.mu.Unlock()
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := page.Execute(writer, map[string]any{"Groups": groups, "Period": period, "Time": now.Format(time.TimeOnly)}); err != nil {
		log.Print(err)
	}
}
