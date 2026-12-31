package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"llmgateway/internal/config"
	"llmgateway/internal/store"
)

// fakeBackend simulates one GPU host's inference server.
type fakeBackend struct {
	mu      sync.Mutex
	running bool
	model   string
	lastModel string
	block   chan struct{} // if non-nil, chat handler blocks until closed
}

func (f *fakeBackend) set(running bool, model string) { f.mu.Lock(); f.running, f.model = running, model; f.mu.Unlock() }
func (f *fakeBackend) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock(); run := f.running; f.mu.Unlock()
		if !run { http.Error(w, "down", 503); return }
		w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/v1/models", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock(); run, m := f.running, f.model; f.mu.Unlock()
		if !run { w.Write([]byte(`{"data":[]}`)); return }
		fmt.Fprintf(w, `{"data":[{"id":%q,"aliases":[%q]}]}`, m, m)
	})
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		var req map[string]json.RawMessage
		_ = json.NewDecoder(r.Body).Decode(&req)
		var m string; _ = json.Unmarshal(req["model"], &m)
		f.mu.Lock(); f.lastModel = m; block := f.block; f.mu.Unlock()
		if block != nil { <-block }
		w.Write([]byte(`{"id":"x","model":"` + m + `","choices":[{"message":{"role":"assistant","content":"hi"}}],"usage":{"prompt_tokens":5,"completion_tokens":3}}`))
	})
	return mux
}

// fakeAgent records actions and drives a fakeBackend.
type fakeAgent struct {
	mu sync.Mutex
	actions []string
	fail bool
	gpuFail bool
	be *fakeBackend
	models map[string]string // action target -> model id
}

func (a *fakeAgent) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/gpu" {
			a.mu.Lock(); fail := a.gpuFail; a.mu.Unlock()
			if fail { http.Error(w, "gpu down", 500); return }
			w.Write([]byte(`{"machine":"test","source":"nvidia-smi","name":"RTX 4090","mem_used_mb":1000,"mem_total_mb":24564,"util":42,"temp_c":55,"watts":210.5}`))
			return
		}
		var req struct{ Action, Target string }
		_ = json.NewDecoder(r.Body).Decode(&req)
		a.mu.Lock(); a.actions = append(a.actions, req.Action+" "+req.Target); fail := a.fail; a.mu.Unlock()
		if fail { http.Error(w, "agent boom", 500); return }
		switch req.Action {
		case "start", "xtx":
			if m, ok := a.models[req.Target]; ok { a.be.set(true, m) }
		case "stop", "xtx-stop":
			a.be.set(false, "")
		}
		w.Write([]byte(`{"ok":true}`))
	})
}
func (a *fakeAgent) recorded() []string { a.mu.Lock(); defer a.mu.Unlock(); return append([]string(nil), a.actions...) }

func regServer(t *testing.T, be4090, beXTX *fakeBackend, ag4090, agXTX *fakeAgent) *Server {
	t.Helper()
	cfg := &config.Config{
		AdminToken: "admin", DBPath: t.TempDir() + "/g.db", MaxBodyBytes: 1 << 20,
		QueueTimeoutS: 5, UpstreamTimeoutS: 10, PricePerKWh: 0.30, GamingMachine: "4090", DrainTimeoutS: 5,
		Machines: []config.Machine{
			{ID: "4090", Kind: "nvidia", AgentURL: httptest.NewServer(ag4090.handler()).URL, AgentToken: "tok", DirectURL: httptest.NewServer(be4090.handler()).URL, GPUWatts: 350},
			{ID: "xtx", Kind: "amd", AgentURL: httptest.NewServer(agXTX.handler()).URL, AgentToken: "tok", DirectURL: httptest.NewServer(beXTX.handler()).URL, GPUWatts: 355},
		},
		Backends: []config.Backend{
			{ID: "glimmer-4090", Machine: "4090", Model: "glimmer15", Unit: "glimmer-solo", Port: 8002, Context: 262144, MaxActive: 1, QueueDepth: 1},
			{ID: "qwen4-4090", Machine: "4090", Model: "qwen4-35b-a3b", Unit: "qwen4-solo", Port: 8002, Context: 262144, MaxActive: 1, QueueDepth: 1},
			{ID: "glimmer-xtx", Machine: "xtx", Model: "glimmer15", AgentAction: "glimmer", Port: 8002, Context: 262144, MaxActive: 1, QueueDepth: 1},
		},
		Models: []config.LogicalModel{{Name: "glimmer", Backends: []string{"glimmer-4090", "glimmer-xtx"}}, {Name: "qwen4", Backends: []string{"qwen4-4090"}}},
		Keys:   []config.APIKey{{Name: "test", Key: "secret-key"}},
	}
	for i := range cfg.Keys { cfg.Keys[i].Hash = config.HashKey(cfg.Keys[i].Key) }
	st, err := store.Open(cfg.DBPath); if err != nil { t.Fatal(err) }
	s := New(cfg, st)
	s.startTimeout, s.stopTimeout = 3*time.Second, 3*time.Second
	return s
}

func newRegEnv(t *testing.T) (*Server, *fakeBackend, *fakeBackend, *fakeAgent, *fakeAgent) {
	be4090 := &fakeBackend{}; beXTX := &fakeBackend{}
	ag4090 := &fakeAgent{be: be4090, models: map[string]string{"glimmer-solo": "glimmer15", "qwen4-solo": "qwen4-35b-a3b"}}
	agXTX := &fakeAgent{be: beXTX, models: map[string]string{"glimmer": "glimmer15"}}
	return regServer(t, be4090, beXTX, ag4090, agXTX), be4090, beXTX, ag4090, agXTX
}

func TestXTXStopUsesXTXStopAndVerifies(t *testing.T) {
	s, _, beXTX, _, agXTX := newRegEnv(t)
	beXTX.set(true, "glimmer15"); s.ProbeAll()
	if err := s.StopBackend(s.cfg.Backend("glimmer-xtx"), true); err != nil { t.Fatal(err) }
	if got := agXTX.recorded(); len(got) != 1 || got[0] != "xtx-stop " { t.Fatalf("want xtx-stop, got %v", got) }
	if s.State("glimmer-xtx").Verified { t.Fatal("backend still verified after stop") }
}

func TestSwitchDrainsAndStopsIncumbent(t *testing.T) {
	s, be4090, _, ag4090, _ := newRegEnv(t)
	be4090.set(true, "glimmer15"); s.ProbeAll()
	if err := s.StartBackend(t.Context(), s.cfg.Backend("qwen4-4090")); err != nil { t.Fatal(err) }
	if !s.State("qwen4-4090").Verified { t.Fatal("qwen4 not verified after switch") }
	rec := ag4090.recorded()
	if len(rec) != 2 || rec[0] != "stop glimmer-solo" || rec[1] != "start qwen4-solo" { t.Fatalf("want stop-then-start, got %v", rec) }
}

func TestStartAlreadyLoadedStopsIncumbent(t *testing.T) {
	s, be4090, _, ag4090, _ := newRegEnv(t)
	be4090.set(true, "glimmer15"); s.ProbeAll()
	// Incumbent marked loaded (e.g. started manually, bypassing the gateway).
	s.mu.Lock(); s.states["qwen4-4090"].Loaded = true; s.states["qwen4-4090"].Verified = true; s.mu.Unlock()
	if err := s.StartBackend(t.Context(), s.cfg.Backend("glimmer-4090")); err != nil { t.Fatal(err) }
	if rec := ag4090.recorded(); len(rec) != 1 || rec[0] != "stop qwen4-solo" { t.Fatalf("want stop of incumbent, got %v", rec) }
}

func TestPreemptStopsBusyIncumbent(t *testing.T) {
	s, be4090, _, ag4090, _ := newRegEnv(t)
	s.cfg.DrainTimeoutS = 1
	be4090.set(true, "glimmer15"); s.ProbeAll()
	s.mu.Lock(); s.states["glimmer-4090"].Active = 1; s.mu.Unlock()
	if err := s.StartBackendPreempt(t.Context(), s.cfg.Backend("qwen4-4090")); err != nil { t.Fatal(err) }
	if !s.State("qwen4-4090").Verified { t.Fatal("qwen4 not verified after preempt") }
	rec := ag4090.recorded()
	if len(rec) != 2 || rec[0] != "stop glimmer-solo" || rec[1] != "start qwen4-solo" { t.Fatalf("want stop-then-start despite busy incumbent, got %v", rec) }
}

func TestSwitchBlockedWhileActive(t *testing.T) {
	s, be4090, _, ag4090, _ := newRegEnv(t)
	s.cfg.DrainTimeoutS = 1
	be4090.set(true, "glimmer15"); s.ProbeAll()
	s.mu.Lock(); s.states["glimmer-4090"].Active = 1; s.mu.Unlock()
	if err := s.StartBackend(t.Context(), s.cfg.Backend("qwen4-4090")); err == nil { t.Fatal("switch while requests active must fail") }
	for _, a := range ag4090.recorded() { if a == "start qwen4-solo" { t.Fatal("must not start new model while incumbent active") } }
}

func TestGamingExcludesDrainsAndWorkRestores(t *testing.T) {
	s, be4090, _, ag4090, _ := newRegEnv(t)
	be4090.set(true, "glimmer15"); s.ProbeAll()
	if err := s.GamingMode(t.Context()); err != nil { t.Fatal(err) }
	if s.State("glimmer-4090").Verified { t.Fatal("4090 still verified in gaming mode") }
	if _, _, err := s.pickBackend("glimmer", "", "", 0, nil, ""); err == nil { t.Fatal("gaming machine must be excluded from routing") }
	if err := s.StartBackend(t.Context(), s.cfg.Backend("glimmer-4090")); err == nil { t.Fatal("autoload/start must be blocked in gaming mode") }
	if err := s.WorkMode(t.Context()); err != nil { t.Fatal(err) }
	if !s.State("glimmer-4090").Verified { t.Fatal("work mode did not restore previous model") }
	found := false
	for _, a := range ag4090.recorded() { if a == "start glimmer-solo" { found = true } }
	if !found { t.Fatalf("work mode did not restart previous unit: %v", ag4090.recorded()) }
}

func TestHardPinNoFallback(t *testing.T) {
	s, _, beXTX, _, _ := newRegEnv(t)
	beXTX.set(true, "glimmer15"); s.ProbeAll()
	if _, _, err := s.pickBackend("glimmer", "4090", "", 0, nil, ""); err == nil { t.Fatal("pin to unloaded 4090 must fail, not fall back to xtx") }
	b, _, err := s.pickBackend("glimmer", "xtx", "", 0, nil, "")
	if err != nil || b.ID != "glimmer-xtx" { t.Fatalf("pin xtx: %v %v", b, err) }
}

func TestLogicalNameTranslatedBeforeForwarding(t *testing.T) {
	s, be4090, _, _, _ := newRegEnv(t)
	be4090.set(true, "glimmer15"); s.ProbeAll()
	srv := httptest.NewServer(s.InferenceHandler()); defer srv.Close()
	req, _ := http.NewRequest("POST", srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"glimmer","messages":[]}`))
	req.Header.Set("Authorization", "Bearer secret-key")
	resp, err := http.DefaultClient.Do(req); if err != nil { t.Fatal(err) }
	io.Copy(io.Discard, resp.Body); resp.Body.Close()
	if resp.StatusCode != 200 { t.Fatalf("status %d", resp.StatusCode) }
	be4090.mu.Lock(); defer be4090.mu.Unlock()
	if be4090.lastModel != "glimmer15" { t.Fatalf("upstream saw model %q, want glimmer15", be4090.lastModel) }
}

func TestQueueDepthEnforced(t *testing.T) {
	s, be4090, _, _, _ := newRegEnv(t)
	be4090.set(true, "glimmer15"); s.ProbeAll()
	block := make(chan struct{}); be4090.mu.Lock(); be4090.block = block; be4090.mu.Unlock()
	srv := httptest.NewServer(s.InferenceHandler()); defer srv.Close()
	do := func() int {
		req, _ := http.NewRequest("POST", srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"glimmer","messages":[]}`))
		req.Header.Set("Authorization", "Bearer secret-key")
		resp, err := http.DefaultClient.Do(req); if err != nil { return -1 }
		io.Copy(io.Discard, resp.Body); resp.Body.Close(); return resp.StatusCode
	}
	results := make(chan int, 3)
	go func() { results <- do() }() // active, blocks in handler
	time.Sleep(200 * time.Millisecond)
	go func() { results <- do() }() // queued (depth 1)
	time.Sleep(200 * time.Millisecond)
	if code := do(); code != 503 { t.Fatalf("third request should be queue-full 503, got %d", code) }
	close(block)
	for i := 0; i < 2; i++ { if c := <-results; c != 200 { t.Fatalf("expected 200, got %d", c) } }
}

func TestRevalidateAfterSlotAcquisition(t *testing.T) {
	s, be4090, _, _, _ := newRegEnv(t)
	be4090.set(true, "glimmer15"); s.ProbeAll()
	block := make(chan struct{}); be4090.mu.Lock(); be4090.block = block; be4090.mu.Unlock()
	srv := httptest.NewServer(s.InferenceHandler()); defer srv.Close()
	do := func() int {
		req, _ := http.NewRequest("POST", srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"glimmer","messages":[]}`))
		req.Header.Set("Authorization", "Bearer secret-key")
		resp, err := http.DefaultClient.Do(req); if err != nil { return -1 }
		io.Copy(io.Discard, resp.Body); resp.Body.Close(); return resp.StatusCode
	}
	results := make(chan int, 2)
	go func() { results <- do() }()
	time.Sleep(200 * time.Millisecond)
	go func() { results <- do() }() // queued
	time.Sleep(200 * time.Millisecond)
	s.mu.Lock(); s.states["glimmer-4090"].Loaded = false; s.states["glimmer-4090"].Verified = false; s.mu.Unlock()
	close(block)
	codes := []int{<-results, <-results}
	if codes[0] != 200 || codes[1] != 503 { t.Fatalf("want [200 503] after invalidation, got %v", codes) }
}

func TestMachineStopPropagatesAgentFailure(t *testing.T) {
	s, be4090, _, ag4090, _ := newRegEnv(t)
	be4090.set(true, "glimmer15"); s.ProbeAll()
	ag4090.mu.Lock(); ag4090.fail = true; ag4090.mu.Unlock()
	mgmt := httptest.NewServer(s.ManagementHandler()); defer mgmt.Close()
	req, _ := http.NewRequest("POST", mgmt.URL+"/admin/stop", bytes.NewReader([]byte(`{"machine":"4090"}`)))
	req.Header.Set("Authorization", "Bearer admin")
	resp, err := http.DefaultClient.Do(req); if err != nil { t.Fatal(err) }
	resp.Body.Close()
	if resp.StatusCode != 409 { t.Fatalf("machine stop with failing agent must be 409, got %d", resp.StatusCode) }
}

func TestAgentLivenessOnlineOfflineAndStale(t *testing.T) {
	s, _, _, ag4090, _ := newRegEnv(t)
	s.ProbeAgents()
	if a, ok := s.AgentStatus("4090"); !ok || !a.Online || a.GPU["name"] != "RTX 4090" { t.Fatalf("want online with GPU data, got %+v ok=%v", a, ok) }
	// Failing poll marks offline.
	ag4090.mu.Lock(); ag4090.gpuFail = true; ag4090.mu.Unlock()
	s.ProbeAgents()
	if a, _ := s.AgentStatus("4090"); a.Online { t.Fatal("failing /gpu poll must mark agent offline") }
	// Stale LastSeen counts as offline even if last poll succeeded.
	ag4090.mu.Lock(); ag4090.gpuFail = false; ag4090.mu.Unlock()
	s.ProbeAgents()
	s.mu.Lock(); s.agents["4090"].LastSeen = time.Now().Add(-2 * time.Hour); s.mu.Unlock()
	if a, _ := s.AgentStatus("4090"); a.Online { t.Fatal("stale LastSeen must count as offline") }
	// Unknown machine reports not-found.
	if _, ok := s.AgentStatus("nope"); ok { t.Fatal("unknown machine should not report agent status") }
}

func TestConcurrentAccessRace(t *testing.T) {
	s, be4090, beXTX, _, _ := newRegEnv(t)
	be4090.set(true, "glimmer15"); beXTX.set(true, "glimmer15")
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1); go func() { defer wg.Done(); for j := 0; j < 20; j++ { s.ProbeAll(); _, _, _ = s.pickBackend("glimmer", "", "", 0, nil, ""); _ = s.State("glimmer-4090") } }()
		wg.Add(1); go func() { defer wg.Done(); for j := 0; j < 20; j++ { s.mu.Lock(); s.reservations["xtx"] = "x"; delete(s.reservations, "xtx"); s.mu.Unlock() } }()
	}
	wg.Wait()
}
