package gateway

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"llmgateway/internal/config"
	"llmgateway/internal/store"
)

func testServer(t *testing.T, backendURL string) *Server {
	t.Helper()
	cfg := &config.Config{
		InferenceAddr: ":0", ManagementAddr: ":0", AdminToken: "admin", DBPath: t.TempDir() + "/g.db",
		MaxBodyBytes: 1 << 20, QueueTimeoutS: 5, UpstreamTimeoutS: 10, PricePerKWh: 0.30,
		Machines: []config.Machine{{ID: "4090", Kind: "nvidia", DirectURL: backendURL, GPUWatts: 350}},
		Backends: []config.Backend{{ID: "glimmer-4090", Machine: "4090", Model: "glimmer15", Port: 8002, Context: 262144, MaxActive: 2, QueueDepth: 2}},
		Models:   []config.LogicalModel{{Name: "glimmer", Backends: []string{"glimmer-4090"}}},
		Keys:     []config.APIKey{{Name: "test", Key: "secret-key"}},
	}
	for i := range cfg.Keys { cfg.Keys[i].Hash = config.HashKey(cfg.Keys[i].Key) }
	st, err := store.Open(cfg.DBPath)
	if err != nil { t.Fatal(err) }
	s := New(cfg, st)
	s.ProbeAll()
	if !s.State("glimmer-4090").Verified { t.Fatalf("backend not verified: %+v", s.State("glimmer-4090")) }
	return s
}

func mockBackend(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"status":"ok"}`)) })
	mux.HandleFunc("/v1/models", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"data":[{"id":"glimmer15","aliases":["glimmer15"]}]}`))
	})
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		var req map[string]json.RawMessage
		_ = json.NewDecoder(r.Body).Decode(&req)
		if _, ok := req["routing"]; ok { t.Error("routing field leaked upstream") }
		var stream bool
		_ = json.Unmarshal(req["stream"], &stream)
		if stream {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"))
			w.Write([]byte("data: [DONE]\n\n"))
			return
		}
		w.Write([]byte(`{"id":"x","model":"glimmer15","choices":[{"message":{"role":"assistant","content":"hi"}}],"usage":{"prompt_tokens":5,"completion_tokens":3}}`))
	})
	return httptest.NewServer(mux)
}

func TestChatNonStreamingAndRoutingStrip(t *testing.T) {
	s := testServer(t, mockBackend(t).URL)
	srv := httptest.NewServer(s.InferenceHandler()); defer srv.Close()
	body := `{"model":"glimmer","messages":[{"role":"user","content":"hi"}],"stream":false,"routing":{"gpu":"4090"},"custom_field":42}`
	req, _ := http.NewRequest("POST", srv.URL+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer secret-key")
	resp, err := http.DefaultClient.Do(req)
	if err != nil { t.Fatal(err) }
	defer resp.Body.Close()
	if resp.StatusCode != 200 { b, _ := io.ReadAll(resp.Body); t.Fatalf("status %d: %s", resp.StatusCode, b) }
}

func TestStreaming(t *testing.T) {
	s := testServer(t, mockBackend(t).URL)
	srv := httptest.NewServer(s.InferenceHandler()); defer srv.Close()
	req, _ := http.NewRequest("POST", srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"glimmer","messages":[],"stream":true}`))
	req.Header.Set("Authorization", "Bearer secret-key")
	resp, err := http.DefaultClient.Do(req)
	if err != nil { t.Fatal(err) }
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(b), "[DONE]") { t.Fatalf("no SSE done: %s", b) }
}

func TestAuthAndUnknownModel(t *testing.T) {
	s := testServer(t, mockBackend(t).URL)
	srv := httptest.NewServer(s.InferenceHandler()); defer srv.Close()
	resp, _ := http.Post(srv.URL+"/v1/chat/completions", "application/json", bytes.NewReader([]byte(`{"model":"glimmer","messages":[]}`)))
	if resp.StatusCode != 401 { t.Fatalf("want 401 got %d", resp.StatusCode) }
	resp.Body.Close()
	req, _ := http.NewRequest("POST", srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"nope","messages":[]}`))
	req.Header.Set("Authorization", "Bearer secret-key")
	resp, _ = http.DefaultClient.Do(req)
	if resp.StatusCode != 404 { t.Fatalf("want 404 got %d", resp.StatusCode) }
	resp.Body.Close()
}

func TestStopBlockedWhileActiveAndReservation(t *testing.T) {
	s := testServer(t, mockBackend(t).URL)
	s.mu.Lock(); s.states["glimmer-4090"].Active = 1; s.mu.Unlock()
	if err := s.StopBackend(s.cfg.Backend("glimmer-4090"), true); err == nil { t.Fatal("stop should be blocked while active") }
	s.mu.Lock(); s.reservations["4090"] = "players"; s.mu.Unlock()
	if _, _, err := s.pickBackend("glimmer", "", "", 0, nil, ""); err == nil { t.Fatal("reserved machine should not route") }
}

func TestMetricsAndStats(t *testing.T) {
	s := testServer(t, mockBackend(t).URL)
	srv := httptest.NewServer(s.ManagementHandler()); defer srv.Close()
	req, _ := http.NewRequest("GET", srv.URL+"/metrics", nil)
	resp, _ := http.DefaultClient.Do(req)
	b, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(b), "llm_requests_total") { t.Fatalf("metrics missing: %s", b) }
	_ = time.Now()
}

func TestStartAlreadyLoadedAndStatusContext(t *testing.T) {
	be := mockBackend(t)
	s := testServer(t, be.URL) // probes, so glimmer-4090 is loaded
	h := s.ManagementHandler()
	call := func(method, path, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer admin")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	var start struct {
		OK            bool `json:"ok"`
		AlreadyLoaded bool `json:"already_loaded"`
	}
	if w := call("POST", "/admin/start", `{"backend":"glimmer-4090"}`); w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &start) != nil || !start.OK || !start.AlreadyLoaded {
		t.Fatalf("start on loaded backend: %d %s", w.Code, w.Body.String())
	}
	var status struct{ Backends map[string]struct{ Context int; Model string } }
	if w := call("GET", "/admin/status", ""); w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &status) != nil {
		t.Fatalf("status: %d %s", w.Code, w.Body.String())
	}
	if b := status.Backends["glimmer-4090"]; b.Context != 262144 || b.Model != "glimmer15" {
		t.Fatalf("status backend: %+v", b)
	}
}
