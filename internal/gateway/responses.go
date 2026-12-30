package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"
)

// handleResponses translates the OpenAI Responses API (used by Codex) into
// chat completions, reusing handleInference for auth, routing and stats,
// then converts the result back. Streaming clients get SSE events built
// from the completed (non-streaming) upstream response.
func (s *Server) handleResponses(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", 405)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, s.cfg.MaxBodyBytes+1))
	if err != nil || int64(len(body)) > s.cfg.MaxBodyBytes {
		http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
		return
	}
	var req map[string]json.RawMessage
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, `{"error":{"message":"invalid json"}}`, 400)
		return
	}
	var model string
	_ = json.Unmarshal(req["model"], &model)
	if model == "" {
		http.Error(w, `{"error":{"message":"model required"}}`, 400)
		return
	}
	chat, err := responsesToChat(req)
	if err != nil {
		http.Error(w, fmt.Sprintf(`{"error":{"message":%q}}`, err.Error()), 400)
		return
	}
	chat["model"] = json.RawMessage(mustJSON(model))
	chat["stream"] = json.RawMessage(`false`)
	out, _ := json.Marshal(chat)
	// Reuse the chat path (auth, routing, autoload, stats) via a synthetic request.
	sub := r.Clone(r.Context())
	sub.Body = io.NopCloser(bytes.NewReader(out))
	sub.ContentLength = int64(len(out))
	sub.URL.Path = "/v1/chat/completions"
	rec := httptest.NewRecorder()
	s.handleInference(rec, sub)
	if rec.Code >= 400 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(rec.Code)
		_, _ = w.Write(rec.Body.Bytes())
		return
	}
	var resp struct {
		Choices []struct {
			Message struct {
				Content   string `json:"content"`
				ToolCalls []struct {
					ID       string `json:"id"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
			TotalTokens      int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || len(resp.Choices) == 0 {
		http.Error(w, `{"error":{"message":"bad upstream response"}}`, 502)
		return
	}
	var stream bool
	_ = json.Unmarshal(req["stream"], &stream)
	id := fmt.Sprintf("resp_%d", time.Now().UnixNano())
	now := time.Now().Unix()
	outResp := map[string]any{
		"id": id, "object": "response", "created_at": now, "status": "completed",
		"model": model, "output": responsesOutput(resp.Choices[0].Message),
		"usage": map[string]any{
			"input_tokens": resp.Usage.PromptTokens, "output_tokens": resp.Usage.CompletionTokens,
			"total_tokens": resp.Usage.TotalTokens,
		},
	}
	if !stream {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(outResp)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	fl, _ := w.(http.Flusher)
	emit := func(event string, data any) {
		b, _ := json.Marshal(data)
		fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
		if fl != nil {
			fl.Flush()
		}
	}
	emit("response.created", map[string]any{"type": "response.created", "response": outResp})
	for _, item := range outResp["output"].([]any) {
		emit("response.output_item.added", map[string]any{"type": "response.output_item.added", "output_index": 0, "item": item})
		if m, ok := item.(map[string]any); ok && m["type"] == "message" {
			for _, c := range m["content"].([]any) {
				if cm, ok := c.(map[string]any); ok && cm["type"] == "output_text" {
					emit("response.output_text.delta", map[string]any{"type": "response.output_text.delta", "output_index": 0, "content_index": 0, "delta": cm["text"]})
				}
			}
		}
		emit("response.output_item.done", map[string]any{"type": "response.output_item.done", "output_index": 0, "item": item})
	}
	emit("response.completed", map[string]any{"type": "response.completed", "response": outResp})
}

func mustJSON(v any) []byte { b, _ := json.Marshal(v); return b }

func responsesOutput(msg struct {
	Content   string `json:"content"`
	ToolCalls []struct {
		ID       string `json:"id"`
		Function struct {
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
		} `json:"function"`
	} `json:"tool_calls"`
}) []any {
	var out []any
	if msg.Content != "" {
		out = append(out, map[string]any{
			"type": "message", "role": "assistant",
			"content": []any{map[string]any{"type": "output_text", "text": msg.Content, "annotations": []any{}}},
		})
	}
	for _, tc := range msg.ToolCalls {
		out = append(out, map[string]any{
			"type": "function_call", "call_id": tc.ID, "name": tc.Function.Name,
			"arguments": tc.Function.Arguments, "status": "completed",
		})
	}
	return out
}

func responsesToChat(req map[string]json.RawMessage) (map[string]json.RawMessage, error) {
	chat := map[string]json.RawMessage{}
	for _, k := range []string{"temperature", "top_p", "max_output_tokens"} {
		if v, ok := req[k]; ok {
			if k == "max_output_tokens" {
				chat["max_tokens"] = v
			} else {
				chat[k] = v
			}
		}
	}
	var msgs []map[string]any
	if raw, ok := req["instructions"]; ok {
		var sys string
		if json.Unmarshal(raw, &sys) == nil && sys != "" {
			msgs = append(msgs, map[string]any{"role": "system", "content": sys})
		}
	}
	var input json.RawMessage
	if v, ok := req["input"]; ok {
		input = v
	}
	var text string
	if json.Unmarshal(input, &text) == nil {
		if text != "" {
			msgs = append(msgs, map[string]any{"role": "user", "content": text})
		}
	} else {
		var items []map[string]json.RawMessage
		if err := json.Unmarshal(input, &items); err != nil {
			return nil, fmt.Errorf("unsupported input")
		}
		for _, it := range items {
			var typ string
			_ = json.Unmarshal(it["type"], &typ)
			switch typ {
			case "message":
				var role string
				_ = json.Unmarshal(it["role"], &role)
				if role == "" {
					role = "user"
				}
				msgs = append(msgs, map[string]any{"role": role, "content": contentText(it["content"])})
			case "function_call_output":
				var callID, output string
				_ = json.Unmarshal(it["call_id"], &callID)
				_ = json.Unmarshal(it["output"], &output)
				msgs = append(msgs, map[string]any{"role": "tool", "tool_call_id": callID, "content": output})
			case "function_call":
				var callID, name, args string
				_ = json.Unmarshal(it["call_id"], &callID)
				_ = json.Unmarshal(it["name"], &name)
				_ = json.Unmarshal(it["arguments"], &args)
				msgs = append(msgs, map[string]any{
					"role": "assistant", "content": nil,
					"tool_calls": []any{map[string]any{
						"id": callID, "type": "function",
						"function": map[string]any{"name": name, "arguments": args},
					}},
				})
			}
		}
	}
	if len(msgs) == 0 {
		return nil, fmt.Errorf("no input messages")
	}
	chat["messages"] = mustJSON(msgs)
	if raw, ok := req["tools"]; ok {
		var tools []map[string]json.RawMessage
		if json.Unmarshal(raw, &tools) == nil {
			var out []any
			for _, t := range tools {
				var typ string
				_ = json.Unmarshal(t["type"], &typ)
				if typ != "function" {
					continue // web_search etc.: not supported upstream
				}
				fn := map[string]any{}
				for _, k := range []string{"name", "description", "parameters"} {
					if v, ok := t[k]; ok {
						fn[k] = json.RawMessage(v)
					}
				}
				out = append(out, map[string]any{"type": "function", "function": fn})
			}
			if len(out) > 0 {
				chat["tools"] = mustJSON(out)
			}
		}
	}
	if raw, ok := req["tool_choice"]; ok {
		var tc string
		if json.Unmarshal(raw, &tc) == nil {
			chat["tool_choice"] = raw
		} else {
			var obj map[string]json.RawMessage
			if json.Unmarshal(raw, &obj) == nil {
				var typ string
				_ = json.Unmarshal(obj["type"], &typ)
				if typ == "function" {
					var name string
					_ = json.Unmarshal(obj["name"], &name)
					chat["tool_choice"] = mustJSON(map[string]any{"type": "function", "function": map[string]any{"name": name}})
				}
			}
		}
	}
	return chat, nil
}

func contentText(raw json.RawMessage) string {
	if raw == nil {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var parts []map[string]json.RawMessage
	if json.Unmarshal(raw, &parts) != nil {
		return ""
	}
	var b strings.Builder
	for _, p := range parts {
		var t string
		_ = json.Unmarshal(p["text"], &t)
		b.WriteString(t)
	}
	return b.String()
}
