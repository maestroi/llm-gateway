package gateway

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func doChat(t *testing.T, srv *httptest.Server, body string) int {
	t.Helper()
	req, _ := http.NewRequest("POST", srv.URL+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer secret-key")
	resp, err := http.DefaultClient.Do(req)
	if err != nil { t.Fatal(err) }
	defer resp.Body.Close()
	_, _ = io.ReadAll(resp.Body)
	return resp.StatusCode
}

func lastBackend(t *testing.T, s *Server) string {
	t.Helper()
	rec, err := s.store.Recent(1)
	if err != nil || len(rec) == 0 { t.Fatalf("no recorded requests: %v", err) }
	return rec[0].Backend
}

func TestDynamicRoutingSplitsAndSticks(t *testing.T) {
	s, be4090, beXTX, _, _ := newRegEnv(t)
	be4090.set(true, "glimmer15"); beXTX.set(true, "glimmer15")
	s.ProbeAll()
	srv := httptest.NewServer(s.InferenceHandler()); defer srv.Close()

	// Conv A blocks on the 4090 (first candidate); conv B must spill to the XTX.
	block := make(chan struct{})
	be4090.mu.Lock(); be4090.block = block; be4090.mu.Unlock()
	done := make(chan int, 1)
	go func() { done <- doChat(t, srv, `{"model":"glimmer","messages":[{"role":"user","content":"conv A"}],"stream":false}`) }()
	time.Sleep(200 * time.Millisecond) // let A acquire the 4090 slot
	if code := doChat(t, srv, `{"model":"glimmer","messages":[{"role":"user","content":"conv B"}],"stream":false}`); code != 200 {
		t.Fatalf("conv B should complete on idle XTX, got %d", code)
	}
	if got := lastBackend(t, s); got != "glimmer-xtx" { t.Fatalf("conv B went to %s, want glimmer-xtx", got) }
	close(block)
	if code := <-done; code != 200 { t.Fatalf("conv A got %d", code) }

	// A again, with grown history: same first message -> sticks to the 4090.
	if code := doChat(t, srv, `{"model":"glimmer","messages":[{"role":"user","content":"conv A"},{"role":"assistant","content":"hi"},{"role":"user","content":"more"}],"stream":false}`); code != 200 {
		t.Fatalf("conv A follow-up got %d", code)
	}
	if got := lastBackend(t, s); got != "glimmer-4090" { t.Fatalf("conv A follow-up went to %s, want glimmer-4090", got) }
}

func TestDeriveSession(t *testing.T) {
	var req map[string]json.RawMessage
	_ = json.Unmarshal([]byte(`{"messages":[{"role":"system","content":"sys"},{"role":"user","content":"hello"},{"role":"user","content":"again"}]}`), &req)
	a := deriveSession(req)
	if a == "" { t.Fatal("expected derived session") }
	_ = json.Unmarshal([]byte(`{"messages":[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"again"}]}`), &req)
	if deriveSession(req) != a { t.Fatal("session must be stable as history grows") }
	_ = json.Unmarshal([]byte(`{"user":"alice","messages":[{"role":"user","content":"hello"}]}`), &req)
	if deriveSession(req) != "user:alice" { t.Fatal("user field should win") }
}
