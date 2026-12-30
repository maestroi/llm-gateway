package gateway

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"llmgateway/internal/config"
	"llmgateway/internal/store"
)

func TestRateLimit(t *testing.T) {
	s := testServer(t, mockBackend(t).URL)
	s.cfg.Keys[0].RatePerMin = 2
	srv := httptest.NewServer(s.InferenceHandler()); defer srv.Close()
	for i := 0; i < 2; i++ {
		req, _ := http.NewRequest("POST", srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"glimmer","messages":[]}`))
		req.Header.Set("Authorization", "Bearer secret-key")
		resp, _ := http.DefaultClient.Do(req); resp.Body.Close()
		if resp.StatusCode != 200 { t.Fatalf("request %d: %d", i, resp.StatusCode) }
	}
	req, _ := http.NewRequest("POST", srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"glimmer","messages":[]}`))
	req.Header.Set("Authorization", "Bearer secret-key")
	resp, _ := http.DefaultClient.Do(req); resp.Body.Close()
	if resp.StatusCode != 429 { t.Fatalf("want 429 got %d", resp.StatusCode) }
}

func TestEmbeddingsPassthrough(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"status":"ok"}`)) })
	mux.HandleFunc("/v1/models", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"data":[{"id":"glimmer15","aliases":["glimmer15"]}]}`)) })
	mux.HandleFunc("/v1/embeddings", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"data":[{"embedding":[0.1,0.2]}],"usage":{"prompt_tokens":4,"total_tokens":4}}`)) })
	s := testServer(t, httptest.NewServer(mux).URL)
	srv := httptest.NewServer(s.InferenceHandler()); defer srv.Close()
	req, _ := http.NewRequest("POST", srv.URL+"/v1/embeddings", strings.NewReader(`{"model":"glimmer","input":"hi"}`))
	req.Header.Set("Authorization", "Bearer secret-key")
	resp, _ := http.DefaultClient.Do(req); b, _ := io.ReadAll(resp.Body); resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(b), "embedding") { t.Fatalf("embeddings: %d %s", resp.StatusCode, b) }
}

func TestKeyDeleteAndRotate(t *testing.T) {
	s := testServer(t, mockBackend(t).URL)
	srv := httptest.NewServer(s.ManagementHandler()); defer srv.Close()
	h := func(method, path, body string) (int, []byte) {
		req, _ := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer admin"); req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req); if err != nil { t.Fatal(err) }
		defer resp.Body.Close(); b, _ := io.ReadAll(resp.Body); return resp.StatusCode, b
	}
	code, b := h("POST", "/admin/keys/rotate", `{"name":"test"}`)
	if code != 200 { t.Fatalf("rotate: %d %s", code, b) }
	var rot struct{ Key string `json:"key"` }; _ = json.Unmarshal(b, &rot)
	if rot.Key == "" || rot.Key == "secret-key" { t.Fatalf("bad rotated key %q", rot.Key) }
	if code, _ := h("DELETE", "/admin/keys?name=test", ""); code != 200 { t.Fatalf("delete: %d", code) }
	if code, _ := h("DELETE", "/admin/keys?name=test", ""); code != 404 { t.Fatalf("second delete want 404 got %d", code) }
}

func TestKeyCreateDurable(t *testing.T) {
	s := testServer(t, mockBackend(t).URL)
	srv := httptest.NewServer(s.ManagementHandler()); defer srv.Close()
	h := func(method, p, body string) (int, []byte) {
		req, _ := http.NewRequest(method, srv.URL+p, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer admin"); req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req); if err != nil { t.Fatal(err) }
		defer resp.Body.Close(); b, _ := io.ReadAll(resp.Body); return resp.StatusCode, b
	}
	code, b := h("POST", "/admin/keys", `{"name":"newapp","policy":"default","models":["glimmer"],"rate_per_min":60}`)
	if code != 200 { t.Fatalf("create: %d %s", code, b) }
	var created struct{ Key string `json:"key"` }; _ = json.Unmarshal(b, &created)
	if !strings.HasPrefix(created.Key, "gw-") { t.Fatalf("server-generated key: %q", created.Key) }
	if code, _ := h("POST", "/admin/keys", `{"name":"newapp"}`); code != 409 { t.Fatalf("duplicate want 409 got %d", code) }
	if code, _ := h("POST", "/admin/keys", `{"name":"bad","models":["nope"]}`); code != 400 { t.Fatalf("unknown model want 400 got %d", code) }
	// Restart: fresh Server + Store on the same DB, config with no keys at all.
	st2, err := store.Open(s.cfg.DBPath); if err != nil { t.Fatal(err) }
	cfg2 := &config.Config{AdminToken: "admin", DBPath: s.cfg.DBPath, Machines: s.cfg.Machines, Backends: s.cfg.Backends, Models: s.cfg.Models}
	s2 := New(cfg2, st2)
	found := false
	for _, k := range s2.cfg.Keys { if k.Name == "newapp" && k.Hash == config.HashKey(created.Key) && k.RatePerMin == 60 { found = true } }
	if !found { t.Fatalf("key not durable across restart: %+v", s2.cfg.Keys) }
}

func TestSessionAffinityHeaderAndRelease(t *testing.T) {
	s := testServer(t, mockBackend(t).URL)
	srv := httptest.NewServer(s.InferenceHandler()); defer srv.Close()
	req, _ := http.NewRequest("POST", srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"glimmer","messages":[]}`))
	req.Header.Set("Authorization", "Bearer secret-key"); req.Header.Set("x-session-affinity", "sess-1")
	resp, err := http.DefaultClient.Do(req); if err != nil { t.Fatal(err) }; resp.Body.Close()
	if resp.StatusCode != 200 { t.Fatalf("chat: %d", resp.StatusCode) }
	s.mu.Lock(); _, pinned := s.affinity["sess-1"]; s.mu.Unlock()
	if !pinned { t.Fatal("x-session-affinity did not pin routing") }
	req, _ = http.NewRequest(http.MethodDelete, srv.URL+"/v1/sessions/sess-1", nil)
	resp, err = http.DefaultClient.Do(req); if err != nil { t.Fatal(err) }; resp.Body.Close()
	if resp.StatusCode != 204 { t.Fatalf("release: %d", resp.StatusCode) }
	s.mu.Lock(); _, pinned = s.affinity["sess-1"]; s.mu.Unlock()
	if pinned { t.Fatal("release did not drop affinity") }
}

func TestDrainingAndUnknownPathReturnJSON(t *testing.T) {
	s := testServer(t, mockBackend(t).URL)
	srv := httptest.NewServer(s.InferenceHandler()); defer srv.Close()
	resp, err := http.Get(srv.URL + "/v1/nope"); if err != nil { t.Fatal(err) }; resp.Body.Close()
	if resp.StatusCode != 404 { t.Fatalf("unknown path: %d", resp.StatusCode) }
	s.Shutdown()
	req, _ := http.NewRequest("POST", srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"glimmer","messages":[]}`))
	req.Header.Set("Authorization", "Bearer secret-key")
	resp, err = http.DefaultClient.Do(req); if err != nil { t.Fatal(err) }; resp.Body.Close()
	if resp.StatusCode != 503 { t.Fatalf("draining: want 503 got %d", resp.StatusCode) }
}

func TestStatsSinceAndGPUHistory(t *testing.T) {
	st, err := store.Open(t.TempDir() + "/g.db"); if err != nil { t.Fatal(err) }
	now := time.Now()
	_ = st.Insert(store.Request{ID: "old", App: "a", Model: "m", Status: 200, PromptTokens: 10, CreatedAt: now.Add(-48 * time.Hour)})
	_ = st.Insert(store.Request{ID: "new", App: "a", Model: "m", Status: 200, PromptTokens: 20, CompletionTokens: 10, DurationMs: 1000, TPS: 20, CreatedAt: now})
	v, _ := st.Stats(now.Add(-24 * time.Hour))
	if v["total"] != int64(1) || v["prompt_tokens"] != int64(20) || v["avg_tps"] != float64(20) { t.Fatalf("since filter: %v", v) }
	_ = st.InsertGPUSample("4090", now.Add(-time.Hour), 1000, 24564, 42, 55, 210, "nvidia-smi")
	_ = st.InsertGPUSample("4090", now, 2000, 24564, 80, 60, 300, "nvidia-smi")
	hist, _ := st.GPUHistory("4090", now.Add(-2*time.Hour), 10)
	if len(hist) != 2 || hist[0].Util != 42 || hist[1].Util != 80 { t.Fatalf("history: %+v", hist) }
	if n1, n2, _ := st.Prune(now.Add(-24 * time.Hour)); n1 != 1 || n2 != 0 { t.Fatalf("prune: %d %d", n1, n2) }
}

func TestIdleUnload(t *testing.T) {
	be := &fakeBackend{running: true, model: "glimmer15"}
	ag := &fakeAgent{be: be, models: map[string]string{"glimmer-solo": "glimmer15"}}
	agentSrv := httptest.NewServer(ag.handler()); defer agentSrv.Close()
	cfg := &config.Config{
		InferenceAddr: ":0", ManagementAddr: ":0", AdminToken: "admin", DBPath: t.TempDir() + "/g.db",
		MaxBodyBytes: 1 << 20, QueueTimeoutS: 5, UpstreamTimeoutS: 10, PricePerKWh: 0.30,
		Machines: []config.Machine{{ID: "4090", Kind: "nvidia", DirectURL: httptest.NewServer(be.handler()).URL, AgentURL: agentSrv.URL, AgentToken: "tok", GPUWatts: 350}},
		Backends: []config.Backend{{ID: "glimmer-4090", Machine: "4090", Model: "glimmer15", Unit: "glimmer-solo", Port: 8002, Context: 262144, MaxActive: 2, QueueDepth: 2, IdleUnloadS: 1}},
		Models:   []config.LogicalModel{{Name: "glimmer", Backends: []string{"glimmer-4090"}}},
		Keys:     []config.APIKey{{Name: "test", Key: "secret-key"}},
	}
	for i := range cfg.Keys { cfg.Keys[i].Hash = config.HashKey(cfg.Keys[i].Key) }
	st, _ := store.Open(cfg.DBPath)
	s := New(cfg, st); s.stopTimeout = 3 * time.Second
	s.ProbeAll()
	if !s.State("glimmer-4090").Verified { t.Fatal("not verified") }
	s.mu.Lock(); s.states["glimmer-4090"].LastUsed = time.Now().Add(-time.Hour); s.mu.Unlock()
	s.IdleUnload()
	if be.running { t.Fatal("idle backend should have been unloaded") }
}

func TestIdleFallback(t *testing.T) {
	be := &fakeBackend{running: true, model: "glimmer15"}
	ag := &fakeAgent{be: be, models: map[string]string{"glimmer": "glimmer15", "9b": "qwen3.5-9b"}}
	agentSrv := httptest.NewServer(ag.handler()); defer agentSrv.Close()
	cfg := &config.Config{
		InferenceAddr: ":0", ManagementAddr: ":0", AdminToken: "admin", DBPath: t.TempDir() + "/g.db",
		MaxBodyBytes: 1 << 20, QueueTimeoutS: 5, UpstreamTimeoutS: 10, PricePerKWh: 0.30, DrainTimeoutS: 5,
		Machines: []config.Machine{{ID: "xtx", Kind: "amd", DirectURL: httptest.NewServer(be.handler()).URL, AgentURL: agentSrv.URL, AgentToken: "tok", IdleFallback: "9b-xtx", IdleFallbackS: 1}},
		Backends: []config.Backend{
			{ID: "glimmer-xtx", Machine: "xtx", Model: "glimmer15", AgentAction: "glimmer", Port: 8002, MaxActive: 1, QueueDepth: 2, AutoLoad: true},
			{ID: "9b-xtx", Machine: "xtx", Model: "qwen3.5-9b", AgentAction: "9b", Port: 8002, MaxActive: 48, QueueDepth: 16, AutoLoad: true},
		},
		Models: []config.LogicalModel{{Name: "glimmer", Backends: []string{"glimmer-xtx"}}, {Name: "9b", Backends: []string{"9b-xtx"}}},
		Keys:   []config.APIKey{{Name: "test", Key: "secret-key"}},
	}
	for i := range cfg.Keys { cfg.Keys[i].Hash = config.HashKey(cfg.Keys[i].Key) }
	st, _ := store.Open(cfg.DBPath)
	s := New(cfg, st); s.stopTimeout = 3 * time.Second
	s.ProbeAll()
	if !s.State("glimmer-xtx").Verified { t.Fatal("glimmer not verified") }
	s.mu.Lock(); s.states["glimmer-xtx"].LastUsed = time.Now().Add(-time.Hour); s.mu.Unlock()
	s.IdleFallback()
	be.mu.Lock(); m := be.model; be.mu.Unlock()
	if m != "qwen3.5-9b" { t.Fatalf("idle xtx should switch to village 9b, got %q", m) }
}

func TestReload(t *testing.T) {
	s := testServer(t, mockBackend(t).URL)
	path := filepath.Join(t.TempDir(), "config.json")
	data, _ := json.Marshal(s.cfg)
	if err := os.WriteFile(path, data, 0o600); err != nil { t.Fatal(err) }
	s.SetConfigPath(path)
	if err := s.Reload(); err != nil { t.Fatalf("reload: %v", err) }
	if !s.State("glimmer-4090").Verified { t.Fatal("state lost on reload") }
	_ = os.WriteFile(path, []byte("{bad"), 0o600)
	if err := s.Reload(); err == nil { t.Fatal("bad config should fail reload") }
	if s.cfg.AdminToken != "admin" { t.Fatal("failed reload clobbered config") }
	_ = bytes.MinRead
}
