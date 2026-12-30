// Command mcp exposes the gateway's management API as MCP tools over stdio,
// so agents (e.g. OpenCode) can inspect status/stats and drive lifecycle
// without shelling out to curl. It is a thin proxy: all auth and logic stay
// in the gateway. Env: LLM_GATEWAY_MGMT (default http://127.0.0.1:8101),
// LLM_GATEWAY_TOKEN (admin token, required for every call).
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

var (
	mgmt = strings.TrimRight(envOr("LLM_GATEWAY_MGMT", "http://127.0.0.1:8101"), "/")
	tok  = os.Getenv("LLM_GATEWAY_TOKEN")
	// Loads can take minutes; admin start/restart block until verified.
	client = &http.Client{Timeout: 4 * time.Minute}
)

func envOr(k, def string) string { if v := os.Getenv(k); v != "" { return v }; return def }

func call(ctx context.Context, method, path string, body any) (string, error) {
	if tok == "" { return "", fmt.Errorf("LLM_GATEWAY_TOKEN not set") }
	var rdr io.Reader
	if body != nil { b, _ := json.Marshal(body); rdr = bytes.NewReader(b) }
	req, err := http.NewRequestWithContext(ctx, method, mgmt+path, rdr)
	if err != nil { return "", err }
	req.Header.Set("Authorization", "Bearer "+tok)
	if body != nil { req.Header.Set("Content-Type", "application/json") }
	resp, err := client.Do(req)
	if err != nil { return "", err }
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 { return "", fmt.Errorf("%s %s: %s: %s", method, path, resp.Status, strings.TrimSpace(string(data))) }
	return string(data), nil
}

func text(s string) (*mcp.CallToolResult, any, error) {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: s}}}, nil, nil
}

// do runs a management call and wraps the result for an MCP tool handler.
func do(ctx context.Context, method, path string, body any) (*mcp.CallToolResult, any, error) {
	out, err := call(ctx, method, path, body)
	if err != nil { return nil, nil, err }
	return text(out)
}

type noArgs struct{}
type sinceArgs struct{ Since string `json:"since,omitempty" jsonschema:"stats window, e.g. 24h, 168h, or all (default all)"` }
type backendArgs struct{ Backend string `json:"backend" jsonschema:"backend id, e.g. glimmer-xtx"` }

func main() {
	s := mcp.NewServer(&mcp.Implementation{Name: "llm-gateway", Version: "1.0.0"}, nil)
	mcp.AddTool(s, &mcp.Tool{Name: "gateway_status", Description: "Gateway status: backends (loaded/verified/starting, load duration, active/queued), machines, agents/GPU, gaming mode, reservations. Call this first to see what is loaded and what is loading."},
		func(ctx context.Context, _ *mcp.CallToolRequest, _ noArgs) (*mcp.CallToolResult, any, error) {
			return do(ctx, http.MethodGet, "/admin/status", nil) })
	mcp.AddTool(s, &mcp.Tool{Name: "gateway_stats", Description: "Usage stats: totals, tokens, avg duration/TTFT/tok/s, per app+model."},
		func(ctx context.Context, _ *mcp.CallToolRequest, a sinceArgs) (*mcp.CallToolResult, any, error) {
			since := a.Since; if since == "" { since = "all" }
			return do(ctx, http.MethodGet, "/admin/stats?since="+url.QueryEscape(since), nil) })
	mcp.AddTool(s, &mcp.Tool{Name: "gateway_recent", Description: "Most recent requests: app, model, backend, status, tokens, duration, decision."},
		func(ctx context.Context, _ *mcp.CallToolRequest, _ noArgs) (*mcp.CallToolResult, any, error) {
			return do(ctx, http.MethodGet, "/admin/recent", nil) })
	for _, t := range []struct{ name, desc, path string }{
		{"gateway_start", "Start/load a backend (drains and stops the incumbent on a shared port). Blocks until verified; can take minutes. No-op returning already_loaded if already loaded.", "/admin/start"},
		{"gateway_stop", "Stop a backend (manual stop; blocks routing to it).", "/admin/stop"},
		{"gateway_restart", "Stop then start a backend.", "/admin/restart"},
	} {
		t := t
		mcp.AddTool(s, &mcp.Tool{Name: t.name, Description: t.desc},
			func(ctx context.Context, _ *mcp.CallToolRequest, a backendArgs) (*mcp.CallToolResult, any, error) {
				if a.Backend == "" { return nil, nil, fmt.Errorf("backend is required") }
				return do(ctx, http.MethodPost, t.path, map[string]string{"backend": a.Backend}) })
	}
	for _, t := range []struct{ name, desc, path string }{
		{"gateway_gaming", "Gaming mode: drain and stop backends on the gaming machine, exclude it from routing.", "/admin/gaming"},
		{"gateway_work", "Work mode: restore the model that was running before gaming mode.", "/admin/work"},
	} {
		t := t
		mcp.AddTool(s, &mcp.Tool{Name: t.name, Description: t.desc},
			func(ctx context.Context, _ *mcp.CallToolRequest, _ noArgs) (*mcp.CallToolResult, any, error) {
				return do(ctx, http.MethodPost, t.path, map[string]any{}) })
	}
	if err := s.Run(context.Background(), &mcp.StdioTransport{}); err != nil { log.Fatal(err) }
}
