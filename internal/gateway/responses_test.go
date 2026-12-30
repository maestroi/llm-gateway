package gateway

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestResponsesNonStreamingAndStreaming(t *testing.T) {
	be := mockBackend(t)
	s := testServer(t, be.URL)
	h := s.InferenceHandler()
	call := func(body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer secret-key")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	w := call(`{"model":"glimmer","input":"hello","instructions":"be brief"}`)
	if w.Code != 200 {
		t.Fatalf("non-streaming: %d %s", w.Code, w.Body.String())
	}
	var resp struct {
		Status string `json:"status"`
		Output []struct {
			Type    string `json:"type"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"output"`
		Usage struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Status != "completed" || len(resp.Output) != 1 || resp.Output[0].Content[0].Text != "hi" || resp.Usage.InputTokens != 5 {
		t.Fatalf("bad response: %+v", resp)
	}
	w = call(`{"model":"glimmer","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}],"stream":true}`)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "event: response.completed") || !strings.Contains(w.Body.String(), `"delta":"hi"`) {
		t.Fatalf("streaming: %d %s", w.Code, w.Body.String())
	}
}
