// Mock OpenAI backend: serves /health and /v1/models with a fixed model id,
// and chat/completions (streaming SSE + non-streaming, usage, tool calls echo).
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"strings"
	"time"
)

func main() {
	addr := flag.String("addr", ":18002", "listen addr")
	model := flag.String("model", "glimmer15", "model id")
	flag.Parse()
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"status":"ok"}`)) })
	mux.HandleFunc("/v1/models", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": []map[string]any{{"id": *model, "object": "model", "owned_by": "mock"}}})
	})
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		var req map[string]json.RawMessage
		_ = json.NewDecoder(r.Body).Decode(&req)
		var stream bool
		_ = json.Unmarshal(req["stream"], &stream)
		if stream {
			w.Header().Set("Content-Type", "text/event-stream")
			fl, _ := w.(http.Flusher)
			for _, tok := range []string{"Hello", " from", " mock"} {
				fmt.Fprintf(w, "data: %s\n\n", must(map[string]any{"id": "chatcmpl-mock", "object": "chat.completion.chunk", "model": *model, "choices": []map[string]any{{"index": 0, "delta": map[string]any{"content": tok}}}}))
				if fl != nil { fl.Flush() }
				time.Sleep(10 * time.Millisecond)
			}
			fmt.Fprintf(w, "data: %s\n\n", must(map[string]any{"id": "chatcmpl-mock", "object": "chat.completion.chunk", "model": *model, "choices": []map[string]any{{"index": 0, "delta": map[string]any{}, "finish_reason": "stop"}}, "usage": map[string]any{"prompt_tokens": 5, "completion_tokens": 3}}))
			fmt.Fprint(w, "data: [DONE]\n\n")
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"id": "chatcmpl-mock", "object": "chat.completion", "model": *model,
			"choices": []map[string]any{{"index": 0, "message": map[string]any{"role": "assistant", "content": "Hello from mock"}, "finish_reason": "stop"}},
			"usage": map[string]any{"prompt_tokens": 5, "completion_tokens": 3}})
	})
	mux.HandleFunc("/v1/completions", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"id": "cmpl-mock", "object": "text_completion", "model": *model, "choices": []map[string]any{{"text": "Hello from mock", "finish_reason": "stop"}}, "usage": map[string]any{"prompt_tokens": 5, "completion_tokens": 3}})
	})
	_ = strings.TrimSpace
	fmt.Println("mock backend", *addr, *model)
	http.ListenAndServe(*addr, mux)
}
func must(v any) string { b, _ := json.Marshal(v); return string(b) }
