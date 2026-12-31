package gateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"sync/atomic"
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"llmgateway/internal/config"
	"llmgateway/internal/store"
)

//go:embed dashboard.html
var dashboardFS embed.FS

type BackendState struct {
	Loaded     bool
	Healthy    bool
	Verified   bool
	LastCheck  time.Time
	Active     int
	Queued     int
	LastUsed   time.Time
	ManualStop bool
	Starting   bool
	// StartingSince is when the current (re)load began; zero when not starting.
	StartingSince time.Time `json:"starting_since,omitempty"`
	// LastLoadMs is how long the last successful load took (0 = never loaded).
	LastLoadMs int64 `json:"last_load_ms,omitempty"`
	Model      string `json:"model,omitempty"`
	Context    int    `json:"context,omitempty"`
	Machine    string `json:"machine,omitempty"`
}

type Server struct {
	cfg   *config.Config
	store *store.Store
	mu    sync.Mutex
	states map[string]*BackendState
	sems  map[string]chan struct{}
	affinity map[string]string
	reservations map[string]string
	gaming bool
	prevModel string // backend id to restore after gaming
	machineLocks map[string]*sync.Mutex
	agents map[string]*AgentInfo // machine -> last agent poll result
	cfgPath string
	rateMu sync.Mutex
	rate   map[string]*rateBucket // key name -> fixed 1-minute window
	prevVerified map[string]bool
	prevAgentOK  map[string]bool
	// test hooks (zero values = production defaults)
	startTimeout time.Duration
	stopTimeout  time.Duration
	metrics struct {
		reqTotal, reqErr, active int64
		tokensIn, tokensOut int64
	}
	metricsMu sync.Mutex
	shuttingDown atomic.Bool
}

// Shutdown marks the server as draining: background lifecycle work
// (idle unload) stops, while in-flight requests finish normally.
func (s *Server) Shutdown() { s.shuttingDown.Store(true) }

func New(cfg *config.Config, st *store.Store) *Server {
	s := &Server{cfg: cfg, store: st, states: map[string]*BackendState{}, sems: map[string]chan struct{}{}, affinity: map[string]string{}, reservations: map[string]string{}, machineLocks: map[string]*sync.Mutex{}, agents: map[string]*AgentInfo{}, rate: map[string]*rateBucket{}, prevVerified: map[string]bool{}, prevAgentOK: map[string]bool{}, startTimeout: 3 * time.Minute, stopTimeout: 30 * time.Second}
	for _, m := range cfg.Machines { s.agents[m.ID] = &AgentInfo{Machine: m.ID} }
	for _, b := range cfg.Backends {
		s.states[b.ID] = &BackendState{Model: b.Model, Context: b.Context, Machine: b.Machine}
		max := b.MaxActive; if max <= 0 { max = 4 }
		s.sems[b.ID] = make(chan struct{}, max)
	}
	s.loadKeys() // DB is the source of truth; config keys seed it on first start
	if used, err := st.LastUsedByBackend(); err == nil { // seed idle timers from history
		for id, t := range used { if s.states[id] != nil { s.states[id].LastUsed = t } }
	}
	return s
}

func (s *Server) SetConfigPath(p string) { s.cfgPath = p }

// loadKeys seeds the DB from config keys not yet stored, then replaces
// cfg.Keys with the DB records (hash only). Caller must hold s.mu, or be New.
func (s *Server) loadKeys() {
	recs, err := s.store.ListKeys(); if err != nil { log.Printf("load keys: %v", err); return }
	known := map[string]bool{}; for _, r := range recs { known[r.Name] = true }
	for _, k := range s.cfg.Keys { // seed only names the DB doesn't know yet
		if known[k.Name] || (k.Key == "" && k.Hash == "") { continue }
		hash := k.Hash; if hash == "" { hash = config.HashKey(k.Key) }
		if err := s.store.UpsertKey(store.APIKeyRecord{Name: k.Name, Hash: hash, Policy: k.Policy, Models: k.Models, RatePerMin: k.RatePerMin}); err == nil { known[k.Name] = true }
	}
	recs, _ = s.store.ListKeys()
	s.cfg.Keys = nil
	for _, r := range recs { s.cfg.Keys = append(s.cfg.Keys, config.APIKey{Name: r.Name, Hash: r.Hash, Policy: r.Policy, Models: r.Models, RatePerMin: r.RatePerMin}) }
}

// Reload re-reads the config file, preserving live backend state for backends
// that still exist. Returns an error and leaves the old config in place on failure.
func (s *Server) Reload() error {
	if s.cfgPath == "" { return fmt.Errorf("no config path set") }
	cfg, err := config.Load(s.cfgPath)
	if err != nil { return err }
	s.mu.Lock(); defer s.mu.Unlock()
	s.cfg = cfg
	for _, b := range cfg.Backends {
		if _, ok := s.states[b.ID]; !ok { s.states[b.ID] = &BackendState{} }
		s.states[b.ID].Model = b.Model
		s.states[b.ID].Context = b.Context
		s.states[b.ID].Machine = b.Machine
		if _, ok := s.sems[b.ID]; !ok { max := b.MaxActive; if max <= 0 { max = 4 }; s.sems[b.ID] = make(chan struct{}, max) }
	}
	for id := range s.agents { if cfg.Machine(id) == nil { delete(s.agents, id) } }
	for _, m := range cfg.Machines { if _, ok := s.agents[m.ID]; !ok { s.agents[m.ID] = &AgentInfo{Machine: m.ID} } }
	s.loadKeys()
	return nil
}

// IdleUnload stops backends idle longer than their idle_unload_seconds.
// Only unloads when loaded, never starting/active/queued, not manually stopped,
// and only after actual gateway use (LastUsed set) — big models take ~15s+ to
// load, so this must be a long grace period, not a hair trigger.
func (s *Server) IdleUnload() {
	if s.shuttingDown.Load() { return } // don't stop backends mid-drain
	now := time.Now()
	for _, b := range s.cfg.Backends {
		if b.IdleUnloadS <= 0 { continue }
		if m := s.cfg.Machine(b.Machine); m != nil && m.IdleFallback != "" { continue } // IdleFallback switches instead of unloading
		st := s.State(b.ID)
		if !st.Loaded || st.Starting || st.Active > 0 || st.Queued > 0 || st.ManualStop || st.LastUsed.IsZero() { continue }
		if now.Sub(st.LastUsed) < time.Duration(b.IdleUnloadS)*time.Second { continue }
		if s.gaming && b.Machine == s.cfg.GamingMachine { continue }
		if err := s.StopBackend(&b, false); err != nil { log.Printf("idle unload %s: %v", b.ID, err) }
	}
}

// IdleFallback switches a machine idle longer than idle_fallback_seconds to
// its idle_fallback backend (e.g. XTX -> village 9b). Only when a non-fallback
// backend is loaded and nothing on the machine is active/queued/starting, so
// it never cold-starts or interrupts work. Requests for other models then
// auto-load back via handleInference.
func (s *Server) IdleFallback() {
	if s.shuttingDown.Load() { return }
	now := time.Now()
	for _, m := range s.cfg.Machines {
		fb := s.cfg.Backend(m.IdleFallback)
		if fb == nil || m.IdleFallbackS <= 0 { continue }
		var lastUsed time.Time
		loadedOther := false
		busy := false
		for _, b := range s.cfg.Backends {
			if b.Machine != m.ID { continue }
			st := s.State(b.ID)
			if st.Active > 0 || st.Queued > 0 || st.Starting { busy = true }
			if st.LastUsed.After(lastUsed) { lastUsed = st.LastUsed }
			if b.ID != fb.ID && st.Loaded { loadedOther = true }
		}
		fst := s.State(fb.ID)
		if busy || fst.Loaded || fst.Starting || !loadedOther || lastUsed.IsZero() { continue }
		if now.Sub(lastUsed) < time.Duration(m.IdleFallbackS)*time.Second { continue }
		if err := s.StartBackend(context.Background(), fb); err != nil { log.Printf("idle fallback %s -> %s: %v", m.ID, fb.ID, err) }
	}
}

type rateBucket struct{ window time.Time; count int }

// allowRate reports whether key may make another request (fixed 1-minute window).
func (s *Server) allowRate(key config.APIKey) bool {
	if key.RatePerMin <= 0 { return true }
	s.rateMu.Lock(); defer s.rateMu.Unlock()
	now := time.Now()
	b, ok := s.rate[key.Name]
	if !ok || now.Sub(b.window) >= time.Minute { b = &rateBucket{window: now}; s.rate[key.Name] = b }
	if b.count >= key.RatePerMin { return false }
	b.count++
	return true
}

func (s *Server) alert(event, detail string) {
	if s.cfg.AlertWebhook == "" { return }
	go func() {
		body, _ := json.Marshal(map[string]any{"event": event, "detail": detail, "ts": time.Now().Format(time.RFC3339)})
		req, _ := http.NewRequest(http.MethodPost, s.cfg.AlertWebhook, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		_, _ = (&http.Client{Timeout: 5 * time.Second}).Do(req)
	}()
}

func (s *Server) lockMachine(id string) func() {
	s.mu.Lock()
	l, ok := s.machineLocks[id]
	if !ok { l = &sync.Mutex{}; s.machineLocks[id] = l }
	s.mu.Unlock()
	l.Lock()
	return l.Unlock
}

// State returns a copy; callers must not mutate shared state.
func (s *Server) State(id string) BackendState {
	s.mu.Lock(); defer s.mu.Unlock()
	if st, ok := s.states[id]; ok { return *st }
	return BackendState{}
}

func (s *Server) auth(r *http.Request) (config.APIKey, bool) {
	tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if tok == "" { tok = r.Header.Get("X-Api-Key") }
	if tok == "" { return config.APIKey{}, false }
	s.mu.Lock(); defer s.mu.Unlock()
	for _, k := range s.cfg.Keys {
		if subtle.ConstantTimeCompare([]byte(config.HashKey(tok)), []byte(k.Hash)) == 1 { return k, true }
	}
	return config.APIKey{}, false
}
func (s *Server) adminAuth(r *http.Request) bool {
	if s.cfg.AdminToken == "" { return false }
	tok := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(r.Header.Get("Authorization")), "Bearer "))
	return subtle.ConstantTimeCompare([]byte(tok), []byte(s.cfg.AdminToken)) == 1
}

func (s *Server) ProbeBackend(ctx context.Context, b *config.Backend) {
	base := s.cfg.BaseURL(b)
	c := &http.Client{Timeout: 5 * time.Second}
	resp, err := c.Get(base + "/health")
	if err != nil {
		s.mu.Lock(); if st, ok := s.states[b.ID]; ok { st.Healthy, st.Loaded, st.Verified = false, false, false; st.LastCheck = time.Now() }; s.mu.Unlock(); return
	}
	resp.Body.Close()
	mresp, err := c.Get(base + "/v1/models")
	if err != nil {
		s.mu.Lock(); if st, ok := s.states[b.ID]; ok { st.Healthy = false; st.LastCheck = time.Now() }; s.mu.Unlock(); return
	}
	defer mresp.Body.Close()
	var mr struct{ Data []struct{ ID string `json:"id"`; Aliases []string `json:"aliases"` } `json:"data"` }
	_ = json.NewDecoder(mresp.Body).Decode(&mr)
	ok := false
	for _, d := range mr.Data {
		if d.ID == b.Model { ok = true }
		for _, a := range d.Aliases { if a == b.Model { ok = true } }
	}
	s.mu.Lock()
	if st, ok2 := s.states[b.ID]; ok2 {
		st.Healthy = mresp.StatusCode == 200; st.Loaded = ok; st.Verified = ok; st.LastCheck = time.Now()
		if s.prevVerified[b.ID] && !ok { s.mu.Unlock(); s.alert("backend_down", b.ID+" no longer verified"); return }
		s.prevVerified[b.ID] = ok
	}
	s.mu.Unlock()
}

func (s *Server) ProbeAll() {
	for _, b := range s.cfg.Backends { s.ProbeBackend(context.Background(), &b) }
	s.ProbeAgents()
}

// AgentInfo is the last known liveness/GPU state of a machine's agent.
// Online is derived: a successful poll within agentStaleAfter.
type AgentInfo struct {
	Machine  string         `json:"machine"`
	Online   bool           `json:"online"`
	LastSeen time.Time      `json:"last_seen,omitempty"`
	GPU      map[string]any `json:"gpu,omitempty"`
	pollOK   bool           `json:"-"`
}

const agentStaleAfter = 45 * time.Second

// ProbeAgents polls each machine's authenticated /gpu endpoint. Machines
// without an agent are left untouched (reported as no-agent, not offline).
func (s *Server) ProbeAgents() {
	for _, m := range s.cfg.Machines {
		if m.AgentURL == "" { continue }
		req, err := http.NewRequest("GET", strings.TrimRight(m.AgentURL, "/")+"/gpu", nil)
		if err != nil { continue }
		req.Header.Set("Authorization", "Bearer "+m.AgentToken)
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		if err != nil || resp.StatusCode != 200 {
			if resp != nil { resp.Body.Close() }
			s.mu.Lock()
			if a, ok := s.agents[m.ID]; ok { a.Online = false; a.pollOK = false }
			wasOK := s.prevAgentOK[m.ID]; s.prevAgentOK[m.ID] = false
			s.mu.Unlock()
			if wasOK { s.alert("agent_offline", m.ID) }
			continue
		}
		var gpu map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&gpu)
		resp.Body.Close()
		s.mu.Lock()
		if a, ok := s.agents[m.ID]; ok { a.Online = true; a.pollOK = true; a.LastSeen = time.Now(); a.GPU = gpu }
		s.prevAgentOK[m.ID] = true
		s.mu.Unlock()
		if s.store != nil && gpu["source"] != "unavailable" {
			_ = s.store.InsertGPUSample(m.ID, time.Now(), intNum(gpu["mem_used_mb"]), intNum(gpu["mem_total_mb"]), intNum(gpu["util"]), intNum(gpu["temp_c"]), floatNum(gpu["watts"]), strVal(gpu["source"]))
		}
	}
}

// AgentStatus returns a copy of the machine's agent info with Online
// recomputed from LastSeen (stale polls count as offline).
func (s *Server) AgentStatus(machine string) (AgentInfo, bool) {
	s.mu.Lock(); defer s.mu.Unlock()
	a, ok := s.agents[machine]
	if !ok { return AgentInfo{}, false }
	out := *a
	out.Online = out.pollOK && !out.LastSeen.IsZero() && time.Since(out.LastSeen) <= agentStaleAfter
	return out, true
}

func intNum(v any) int { if n, ok := v.(float64); ok { return int(n) }; return 0 }
func floatNum(v any) float64 { if n, ok := v.(float64); ok { return n }; return 0 }
func strVal(v any) string { if s, ok := v.(string); ok { return s }; return "" }

func (s *Server) agentCall(machine, action, target string) (int, []byte, error) {
	m := s.cfg.Machine(machine)
	if m == nil || m.AgentURL == "" { return 0, nil, fmt.Errorf("no agent for %s", machine) }
	body, _ := json.Marshal(map[string]string{"action": action, "target": target})
	req, _ := http.NewRequest("POST", strings.TrimRight(m.AgentURL, "/")+"/admin/action", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+m.AgentToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil { return 0, nil, err }
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data, nil
}

// switchOutLocked stops other loaded backends on the same machine+port,
// draining active requests first. With force, the incumbent is stopped
// immediately (in-flight requests on it are cut) — used when a preferred
// backend takes over via autoload. Caller holds the machine lock (not s.mu).
func (s *Server) switchOutLocked(b *config.Backend, force bool) error {
	var others []*config.Backend
	s.mu.Lock()
	for id, st := range s.states {
		if id == b.ID || !st.Loaded { continue }
		if bb := s.cfg.Backend(id); bb != nil && bb.Machine == b.Machine && bb.Port == b.Port { others = append(others, bb) }
	}
	s.mu.Unlock()
	if len(others) == 0 { return nil }
	if !force {
		if err := s.waitDrain(b.Machine, time.Duration(s.cfg.DrainTimeoutS)*time.Second); err != nil { return err }
	}
	for _, o := range others {
		if err := s.stopLockedForce(o, false, force); err != nil { return fmt.Errorf("switch: stopping %s: %w", o.ID, err) }
	}
	return nil
}

func (s *Server) StartBackend(ctx context.Context, b *config.Backend) error {
	unlock := s.lockMachine(b.Machine)
	defer unlock()
	return s.startLocked(ctx, b, false)
}

// StartBackendPreempt starts b, force-stopping any incumbent on the same
// machine+port even if it is busy. Reserved for the preferred backend in
// autoload, so a busy idle-fallback (e.g. 9b) yields instead of blocking.
func (s *Server) StartBackendPreempt(ctx context.Context, b *config.Backend) error {
	unlock := s.lockMachine(b.Machine)
	defer unlock()
	return s.startLocked(ctx, b, true)
}

func (s *Server) startLocked(ctx context.Context, b *config.Backend, force bool) error {
	s.mu.Lock()
	if s.states[b.ID].Starting { s.mu.Unlock(); return fmt.Errorf("start already in progress for %s", b.ID) }
	alreadyLoaded := s.states[b.ID].Loaded
	s.mu.Unlock()
	// Precedence: even when already loaded, stop any incumbent on the same
	// machine+port (e.g. started manually, bypassing the gateway). The
	// early return used to skip switchOutLocked entirely.
	if alreadyLoaded {
		return s.switchOutLocked(b, force)
	}
	s.mu.Lock()
	if s.gaming && b.Machine == s.cfg.GamingMachine { s.mu.Unlock(); return fmt.Errorf("gaming mode: %s is excluded", b.Machine) }
	if holder, ok := s.reservations[b.Machine]; ok { s.mu.Unlock(); return fmt.Errorf("machine %s reserved by %s", b.Machine, holder) }
	startedAt := time.Now()
	s.states[b.ID].Starting = true
	s.states[b.ID].StartingSince = startedAt
	s.mu.Unlock()
	defer func() { s.mu.Lock(); s.states[b.ID].Starting = false; s.states[b.ID].StartingSince = time.Time{}; s.mu.Unlock() }()
	// Switching models on a shared port: drain (or force-stop), then stop the incumbent.
	if err := s.switchOutLocked(b, force); err != nil { return err }
	if m := s.cfg.Machine(b.Machine); m != nil && m.Maintenance { return fmt.Errorf("machine %s in maintenance", b.Machine) }
	action, target := "start", b.Unit
	if b.AgentAction != "" { action, target = "xtx", b.AgentAction }
	if m := s.cfg.Machine(b.Machine); m != nil && m.AgentURL != "" {
		if code, data, err := s.agentCall(b.Machine, action, target); err != nil || code >= 300 {
			return fmt.Errorf("agent %s: %v %s", b.Machine, err, data)
		}
	} else if b.Unit != "" {
		if err := runSystemctl("start", b.Unit); err != nil { return err }
	}
	deadline := time.Now().Add(s.startTimeout)
	for time.Now().Before(deadline) {
		s.ProbeBackend(ctx, b)
		if s.State(b.ID).Verified { s.mu.Lock(); s.states[b.ID].ManualStop = false; s.states[b.ID].LastLoadMs = time.Since(startedAt).Milliseconds(); s.mu.Unlock(); return nil }
		time.Sleep(200 * time.Millisecond)
	}
	return fmt.Errorf("backend %s did not become ready/verified", b.ID)
}

func (s *Server) StopBackend(b *config.Backend, manual bool) error {
	unlock := s.lockMachine(b.Machine)
	defer unlock()
	return s.stopLocked(b, manual)
}

func (s *Server) stopLocked(b *config.Backend, manual bool) error {
	return s.stopLockedForce(b, manual, false)
}

func (s *Server) stopLockedForce(b *config.Backend, manual, force bool) error {
	s.mu.Lock()
	if !force && s.states[b.ID].Active > 0 { s.mu.Unlock(); return fmt.Errorf("backend %s has %d active requests", b.ID, s.states[b.ID].Active) }
	s.mu.Unlock()
	// XTX backends: xtx-model has no stop; use the agent's xtx-stop action.
	if b.AgentAction == "" && b.Unit == "" { return fmt.Errorf("backend %s has neither unit nor agent_action", b.ID) }
	action, target := "stop", b.Unit
	if b.AgentAction != "" { action, target = "xtx-stop", "" }
	if m := s.cfg.Machine(b.Machine); m != nil && m.AgentURL != "" {
		if code, data, err := s.agentCall(b.Machine, action, target); err != nil || code >= 300 { return fmt.Errorf("agent: %v %s", err, data) }
	} else if b.Unit != "" {
		if err := runSystemctl("stop", b.Unit); err != nil { return err }
	}
	// Verify shutdown: backend must stop verifying as loaded.
	deadline := time.Now().Add(s.stopTimeout)
	for time.Now().Before(deadline) {
		s.ProbeBackend(context.Background(), b)
		if !s.State(b.ID).Verified { break }
		time.Sleep(200 * time.Millisecond)
	}
	if s.State(b.ID).Verified { return fmt.Errorf("backend %s still verified after stop", b.ID) }
	s.mu.Lock(); s.states[b.ID].Loaded = false; s.states[b.ID].Verified = false; if manual { s.states[b.ID].ManualStop = true }; s.mu.Unlock()
	return nil
}

// eligibleLocked checks routing eligibility. Caller holds s.mu.
func (s *Server) eligibleLocked(b *config.Backend, pin, session string, wantCtx int, app string) bool {
	st := s.states[b.ID]
	if !st.Loaded || !st.Verified || st.ManualStop { return false }
	if pin != "" && b.Machine != pin { return false } // hard constraint
	if s.gaming && b.Machine == s.cfg.GamingMachine { return false }
	if m := s.cfg.Machine(b.Machine); m != nil && m.Maintenance { return false }
	// Reserved machines route only to the holder app (matched by key name).
	if holder, res := s.reservations[b.Machine]; res && holder != app { return false }
	if wantCtx > 0 && b.Context > 0 && b.Context < wantCtx { return false }
	return true
}

func (s *Server) pickBackend(logical, pin, session string, wantCtx int, exclude map[string]bool, app string) (*config.Backend, string, error) {
	lm := s.cfg.Logical(logical)
	if lm == nil { // the name of a backend's own model, as /v1/models lists it: only backends that serve exactly that
		lm = &config.LogicalModel{Name: logical}
		for _, b := range s.cfg.Backends { if b.Model == logical { lm.Backends = append(lm.Backends, b.ID) } }
	}
	if len(lm.Backends) == 0 { return nil, "", fmt.Errorf("unknown model %q", logical) }
	type cand struct{ b *config.Backend; score int }
	var cands []cand
	s.mu.Lock(); defer s.mu.Unlock()
	for _, id := range lm.Backends {
		if exclude[id] { continue }
		b := s.cfg.Backend(id); if b == nil { continue }
		if !s.eligibleLocked(b, pin, session, wantCtx, app) { continue }
		score := 0
		if session != "" && s.affinity[session] == id { score += 50 }
		score -= s.states[id].Active * 10
		cands = append(cands, cand{b, score})
	}
	if len(cands) == 0 {
		if pin != "" { return nil, "", fmt.Errorf("no healthy loaded backend for %q on pinned machine %q", logical, pin) }
		return nil, "", fmt.Errorf("no healthy loaded backend for %q (start it first, e.g. llm start %s)", logical, logical)
	}
	sort.SliceStable(cands, func(i, j int) bool { return cands[i].score > cands[j].score })
	reason := "only-eligible"
	if pin != "" { reason = "pinned:" + pin } else if session != "" && s.affinity[session] == cands[0].b.ID { reason = "affinity" } else if len(cands) > 1 { reason = "least-active" }
	return cands[0].b, fmt.Sprintf("%s, score=%d, active=%d", reason, cands[0].score, s.states[cands[0].b.ID].Active), nil
}

// deriveSession returns a stable key for a conversation: the `user` field if
// present, else a hash of the first user message (unchanged as history grows).
// Empty when there is no user message to key on.
func deriveSession(req map[string]json.RawMessage) string {
	if raw, ok := req["user"]; ok {
		var u string
		if json.Unmarshal(raw, &u) == nil && u != "" { return "user:" + u }
	}
	var msgs []struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	}
	if json.Unmarshal(req["messages"], &msgs) != nil { return "" }
	for _, m := range msgs {
		if m.Role != "user" { continue }
		var text string
		if json.Unmarshal(m.Content, &text) == nil { text = strings.TrimSpace(text) } else {
			var parts []struct{ Text string `json:"text"` }
			if json.Unmarshal(m.Content, &parts) == nil {
				for _, p := range parts { text += p.Text }
			}
		}
		if text == "" { continue }
		return fmt.Sprintf("conv:%x", sha256.Sum256([]byte(text)))
	}
	return ""
}

type routingPrefs struct {
	GPU     string `json:"gpu,omitempty"`
	Session string `json:"session,omitempty"`
	Context int    `json:"context,omitempty"`
}

func (s *Server) handleInference(w http.ResponseWriter, r *http.Request) {
	if s.shuttingDown.Load() { // draining: fail fast with a retryable 503, not a dropped connection
		http.Error(w, `{"error":{"message":"gateway shutting down, retry shortly"}}`, http.StatusServiceUnavailable); return
	}
	key, ok := s.auth(r)
	app := key.Name
	if !ok { http.Error(w, `{"error":{"message":"invalid api key"}}`, http.StatusUnauthorized); return }
	if !s.allowRate(key) { http.Error(w, `{"error":{"message":"rate limit exceeded"}}`, http.StatusTooManyRequests); return }
	if r.Method != http.MethodPost { http.Error(w, "method not allowed", 405); return }
	body, err := io.ReadAll(io.LimitReader(r.Body, s.cfg.MaxBodyBytes+1))
	if err != nil || int64(len(body)) > s.cfg.MaxBodyBytes { http.Error(w, "request too large", http.StatusRequestEntityTooLarge); return }
	var req map[string]json.RawMessage
	if err := json.Unmarshal(body, &req); err != nil { http.Error(w, "invalid json", 400); return }
	var model string
	_ = json.Unmarshal(req["model"], &model)
	if model == "" { http.Error(w, `{"error":{"message":"model required"}}`, 400); return }
	prefs := routingPrefs{}
	if v := r.Header.Get("X-GPU"); v != "" { prefs.GPU = v }
	if v := r.Header.Get("X-Session-Id"); v != "" { prefs.Session = v }
	if prefs.Session == "" { prefs.Session = r.Header.Get("x-session-affinity") } // opencode's header name
	if raw, ok := req["routing"]; ok {
		_ = json.Unmarshal(raw, &prefs)
		if r.Header.Get("X-GPU") != "" { prefs.GPU = r.Header.Get("X-GPU") }
		delete(req, "routing")
	}
	if i := strings.Index(model, ":"); i > 0 && !strings.Contains(model, "/") {
		prefs.GPU, model = model[:i], model[i+1:]
	}
	// Dynamic routing: clients that send no session id (e.g. OpenCode) get
	// one derived from the conversation, so the first request picks the
	// least-active backend and later turns stick to it (prompt cache).
	if prefs.Session == "" && prefs.GPU == "" {
		prefs.Session = deriveSession(req)
	}
	if !key.Allows(model) { http.Error(w, `{"error":{"message":"this key may not use that model"}}`, http.StatusForbidden); return }
	var logical string
	if s.cfg.Logical(model) != nil { logical = model } else {
		for _, b := range s.cfg.Backends { if b.Model == model { logical = model; break } }
		if logical == "" { http.Error(w, fmt.Sprintf(`{"error":{"message":"unknown model %q"}}`, model), 404); return }
	}
	queueStart := time.Now()
	exclude := map[string]bool{}
	var b *config.Backend
	var decision string
	autoLoaded, repicked := false, false
	// Pick -> queue -> acquire -> revalidate. Re-pick (excluding stale
	// candidates) if eligibility changed while waiting.
	for attempt := 0; attempt < len(s.cfg.Backends)+1; attempt++ {
		if attempt > 0 { repicked = true }
		var err error
		b, decision, err = s.pickBackend(logical, prefs.GPU, prefs.Session, prefs.Context, exclude, app)
		if err != nil {
			if lm := s.cfg.Logical(logical); lm != nil {
				for i, id := range lm.Backends {
					if exclude[id] { continue }
					if bb := s.cfg.Backend(id); bb != nil && bb.AutoLoad && (prefs.GPU == "" || bb.Machine == prefs.GPU) {
						// Preferred (first-listed) backend preempts a busy
						// incumbent on its machine; fallbacks drain normally.
						start := s.StartBackend
						if i == 0 { start = s.StartBackendPreempt }
						if e := start(r.Context(), bb); e == nil { autoLoaded = true; break }
					}
				}
				b, decision, err = s.pickBackend(logical, prefs.GPU, prefs.Session, prefs.Context, exclude, app)
			}
			if err != nil { http.Error(w, fmt.Sprintf(`{"error":{"message":%q}}`, err.Error()), 503); return }
		}
		if autoLoaded {
			// Priority takeover: a real model autoloading yields the GPU to
			// the idle-fallback (e.g. 9b on XTX) even if it is busy.
			for _, m := range s.cfg.Machines {
				fb := s.cfg.Backend(m.IdleFallback)
				if fb == nil || fb.ID == b.ID || !s.State(fb.ID).Loaded { continue }
				unlock := s.lockMachine(fb.Machine); err := s.stopLockedForce(fb, false, true); unlock()
				if err != nil { log.Printf("preempt idle fallback %s: %v", fb.ID, err) }
			}
		}
		// Enforce configured queue depth.
		qd := b.QueueDepth; if qd <= 0 { qd = 4 }
		s.mu.Lock()
		if s.states[b.ID].Queued >= qd { s.mu.Unlock(); exclude[b.ID] = true; continue }
		s.states[b.ID].Queued++
		s.mu.Unlock()
		acquired := false
		select {
		case s.sems[b.ID] <- struct{}{}: acquired = true
		case <-time.After(time.Duration(s.cfg.QueueTimeoutS) * time.Second):
		case <-r.Context().Done():
		}
		s.mu.Lock(); s.states[b.ID].Queued--; s.mu.Unlock()
		if !acquired {
			if r.Context().Err() != nil { return }
			http.Error(w, `{"error":{"message":"queue timeout"}}`, 503); return
		}
		// Revalidate eligibility after acquiring the slot.
		s.mu.Lock(); ok := s.eligibleLocked(b, prefs.GPU, prefs.Session, prefs.Context, app); s.mu.Unlock()
		if !ok { <-s.sems[b.ID]; exclude[b.ID] = true; continue }
		break
	}
	if b == nil { http.Error(w, `{"error":{"message":"no eligible backend"}}`, 503); return }
	if autoLoaded { decision = "auto-loaded: " + decision }
	if repicked { decision = "re-picked: " + decision }
	fallback := ""
	for id := range exclude { fallback = id; break } // backend skipped on re-pick
	queueMs := time.Since(queueStart).Milliseconds()
	s.mu.Lock(); s.states[b.ID].Active++; s.states[b.ID].LastUsed = time.Now(); if prefs.Session != "" { s.affinity[prefs.Session] = b.ID }; s.mu.Unlock()
	defer func() { <-s.sems[b.ID]; s.mu.Lock(); s.states[b.ID].Active--; s.mu.Unlock() }()
	s.metricsMu.Lock(); s.metrics.active++; s.metrics.reqTotal++; s.metricsMu.Unlock()
	defer func() { s.metricsMu.Lock(); s.metrics.active--; s.metricsMu.Unlock() }()

	// Translate logical name to the actual backend model id before forwarding.
	if mb, _ := json.Marshal(b.Model); mb != nil { req["model"] = mb }
	out, _ := json.Marshal(req)
	upReq, _ := http.NewRequestWithContext(r.Context(), http.MethodPost, s.cfg.BaseURL(b)+r.URL.Path, bytes.NewReader(out))
	for k, vs := range r.Header {
		if strings.EqualFold(k, "Authorization") || strings.EqualFold(k, "X-Api-Key") { continue }
		for _, v := range vs { upReq.Header.Add(k, v) }
	}
	upReq.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: time.Duration(s.cfg.UpstreamTimeoutS) * time.Second}
	start := time.Now()
	resp, err := client.Do(upReq)
	if err != nil {
		s.record(app, logical, b, 502, false, 0, 0, 0, time.Since(start), queueMs, decision, fallback)
		http.Error(w, `{"error":{"message":"upstream unavailable"}}`, 502); return
	}
	defer resp.Body.Close()
	for k, vs := range resp.Header {
		if strings.EqualFold(k, "Transfer-Encoding") { continue }
		for _, v := range vs { w.Header().Add(k, v) }
	}
	w.WriteHeader(resp.StatusCode)
	var stream bool
	_ = json.Unmarshal(req["stream"], &stream)
	var buf bytes.Buffer
	// Record time to first byte (headers alone are not TTFT for streaming).
	ttfb := int64(-1)
	tee := io.TeeReader(&firstByteReader{r: resp.Body, start: start, ttfb: &ttfb}, &buf)
	_, _ = io.Copy(w, tee)
	dur := time.Since(start)
	pt, ct := parseUsage(buf.Bytes(), stream)
	s.record(app, logical, b, resp.StatusCode, stream, pt, ct, ttfb, dur, queueMs, decision, fallback)
	if resp.StatusCode >= 400 { s.metricsMu.Lock(); s.metrics.reqErr++; s.metricsMu.Unlock() }
}

// firstByteReader stamps *ttfb on the first successful Read.
type firstByteReader struct {
	r     io.Reader
	start time.Time
	ttfb  *int64
	done  bool
}

func (f *firstByteReader) Read(p []byte) (int, error) {
	n, err := f.r.Read(p)
	if n > 0 && !f.done { f.done = true; *f.ttfb = time.Since(f.start).Milliseconds() }
	return n, err
}

func parseUsage(data []byte, stream bool) (int, int) {
	if stream {
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "data: ") && strings.Contains(line, `"usage"`) {
				var v struct{ Usage struct{ PromptTokens int `json:"prompt_tokens"`; CompletionTokens int `json:"completion_tokens"` } `json:"usage"` }
				if json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &v) == nil { return v.Usage.PromptTokens, v.Usage.CompletionTokens }
			}
		}
		return 0, 0
	}
	var v struct{ Usage struct{ PromptTokens int `json:"prompt_tokens"`; CompletionTokens int `json:"completion_tokens"` } `json:"usage"` }
	if json.Unmarshal(data, &v) == nil { return v.Usage.PromptTokens, v.Usage.CompletionTokens }
	return 0, 0
}

func (s *Server) record(app, model string, b *config.Backend, status int, stream bool, pt, ct int, ttfb int64, dur time.Duration, queueMs int64, decision, fallback string) {
	if ttfb < 0 { ttfb = 0 }
	var tps float64
	gen := dur // streaming: exclude TTFT (prefill) so tok/s reflects decode only
	if stream && ttfb > 0 && dur > time.Duration(ttfb)*time.Millisecond { gen = dur - time.Duration(ttfb)*time.Millisecond }
	if ct > 0 && gen.Seconds() > 0 { tps = float64(ct) / gen.Seconds() }
	cost := 0.0
	if m := s.cfg.Machine(b.Machine); m != nil && m.GPUWatts > 0 {
		cost = m.GPUWatts / 1000 * dur.Hours() * s.cfg.PricePerKWh // estimated
	}
	s.metricsMu.Lock(); s.metrics.tokensIn += int64(pt); s.metrics.tokensOut += int64(ct); s.metricsMu.Unlock()
	_ = s.store.Insert(store.Request{ID: fmt.Sprintf("%d-%s", time.Now().UnixNano(), b.ID), App: app, Model: model, Backend: b.ID, Machine: b.Machine, Status: status, Stream: boolInt(stream), PromptTokens: pt, CompletionTokens: ct, TTFBMs: ttfb, DurationMs: dur.Milliseconds(), QueueMs: queueMs, TPS: tps, Cost: cost, Decision: decision, Fallback: fallback, CreatedAt: time.Now()})
}
func boolInt(b bool) int { if b { return 1 }; return 0 }

func randomHex(n int) string {
	b := make([]byte, n); _, _ = rand.Read(b)
	return fmt.Sprintf("%x", b)
}

func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	key, ok := s.auth(r)
	if !ok { http.Error(w, "unauthorized", 401); return }
	// Ready: a backend for this name may take requests now. Every configured model stays listed, so without it a client
	// cannot tell a model that is off or not loaded from one that answers.
	type entry struct{ ID string `json:"id"`; Object string `json:"object"`; Created int64 `json:"created"`; OwnedBy string `json:"owned_by"`; Ready bool `json:"ready"` }
	s.mu.Lock(); defer s.mu.Unlock()
	ready := func(ok func(b *config.Backend) bool) bool {
		for i := range s.cfg.Backends {
			if b := &s.cfg.Backends[i]; ok(b) && s.eligibleLocked(b, "", "", 0, "") { return true }
		}
		return false
	}
	var data []entry
	seen := map[string]bool{}
	for _, lm := range s.cfg.Models {
		if !seen[lm.Name] && key.Allows(lm.Name) { data = append(data, entry{lm.Name, "model", time.Now().Unix(), "llm-gateway", ready(func(b *config.Backend) bool { return slices.Contains(lm.Backends, b.ID) })}); seen[lm.Name] = true }
	}
	for _, b := range s.cfg.Backends {
		if !seen[b.Model] && key.Allows(b.Model) { data = append(data, entry{b.Model, "model", time.Now().Unix(), b.Machine, ready(func(o *config.Backend) bool { return o.Model == b.Model })}); seen[b.Model] = true }
	}
	json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": data})
}

func (s *Server) InferenceHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/models", s.handleModels)
	mux.HandleFunc("/v1/chat/completions", s.handleInference)
	mux.HandleFunc("/v1/responses", s.handleResponses)
	mux.HandleFunc("/v1/completions", s.handleInference)
	mux.HandleFunc("/v1/embeddings", s.handleInference)
	// OpenLoop releases a finished session's slot here (muse-server extension).
	// Unauthenticated by design: it only drops routing affinity, and OpenLoop
	// sends no key. Unknown ids are a no-op.
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		// JSON error shape (not Go's plain-text 404): clients like OpenCode
		// only retry 5xx, and a bare 404 looks like a permanent failure.
		http.Error(w, `{"error":{"message":"not found"}}`, http.StatusNotFound)
	})
	mux.HandleFunc("/v1/sessions/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete { http.Error(w, "method not allowed", 405); return }
		s.mu.Lock(); delete(s.affinity, strings.TrimPrefix(r.URL.Path, "/v1/sessions/")); s.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"status":"ok"}`)) })
	return mux
}

func (s *Server) ManagementHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" { http.NotFound(w, r); return }
		data, _ := dashboardFS.ReadFile("dashboard.html")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(data)
	})
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/admin/", s.admin)
	return mux
}

func (s *Server) machineActive(machine string) int {
	s.mu.Lock(); defer s.mu.Unlock()
	n := 0
	for id, st := range s.states { if bb := s.cfg.Backend(id); bb != nil && bb.Machine == machine { n += st.Active } }
	return n
}

func (s *Server) waitDrain(machine string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if s.machineActive(machine) == 0 { return nil }
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("drain timeout: %s still has %d active requests", machine, s.machineActive(machine))
}

// GamingMode excludes the gaming machine from routing/autoload, drains it,
// stops loaded backends and verifies shutdown. Errors are propagated.
func (s *Server) GamingMode(ctx context.Context) error {
	machine := s.cfg.GamingMachine
	unlock := s.lockMachine(machine)
	defer unlock()
	s.mu.Lock()
	if !s.gaming {
		// Remember the first loaded backend on the machine for work-mode restore.
		for _, b := range s.cfg.Backends {
			if b.Machine == machine && s.states[b.ID].Loaded && !s.states[b.ID].ManualStop { s.prevModel = b.ID; break }
		}
		s.gaming = true
	}
	s.mu.Unlock()
	if err := s.waitDrain(machine, time.Duration(s.cfg.DrainTimeoutS)*time.Second); err != nil { return err }
	var errs []error
	for i := range s.cfg.Backends {
		b := &s.cfg.Backends[i]
		if b.Machine != machine { continue }
		if !s.State(b.ID).Loaded { continue }
		if err := s.stopLocked(b, false); err != nil { errs = append(errs, fmt.Errorf("%s: %w", b.ID, err)) }
	}
	return errors.Join(errs...)
}

// WorkMode restores the model that was running before gaming mode.
func (s *Server) WorkMode(ctx context.Context) error {
	machine := s.cfg.GamingMachine
	unlock := s.lockMachine(machine)
	defer unlock()
	s.mu.Lock()
	s.gaming = false
	prev := s.prevModel
	s.prevModel = ""
	s.mu.Unlock()
	if prev == "" { return nil }
	b := s.cfg.Backend(prev)
	if b == nil { return fmt.Errorf("unknown previous backend %q", prev) }
	if s.State(prev).ManualStop { return nil } // respect manual stops
	return s.startLocked(ctx, b, false)
}

func (s *Server) admin(w http.ResponseWriter, r *http.Request) {
	if !s.adminAuth(r) { http.Error(w, "unauthorized", 401); return }
	rest := strings.TrimPrefix(r.URL.Path, "/admin/")
	switch {
	case rest == "status" && r.Method == http.MethodGet:
		s.ProbeAll()
		s.mu.Lock()
		out := map[string]any{"gaming": s.gaming, "reservations": map[string]string{}, "backends": map[string]any{}, "machines": s.cfg.Machines, "agents": map[string]any{}}
		for k, v := range s.reservations { out["reservations"].(map[string]string)[k] = v }
		for id, st := range s.states { out["backends"].(map[string]any)[id] = *st }
		for _, m := range s.cfg.Machines {
			if m.AgentURL == "" { out["agents"].(map[string]any)[m.ID] = map[string]any{"machine": m.ID, "online": false, "no_agent": true}; continue }
			if a, ok := s.agents[m.ID]; ok { cp := *a; cp.Online = cp.pollOK && !cp.LastSeen.IsZero() && time.Since(cp.LastSeen) <= agentStaleAfter; out["agents"].(map[string]any)[m.ID] = cp }
		}
		s.mu.Unlock()
		json.NewEncoder(w).Encode(out)
	case rest == "stats" && r.Method == http.MethodGet:
		var since time.Time
		if d := r.URL.Query().Get("since"); d != "" && d != "all" {
			dur, err := time.ParseDuration(d); if err != nil { http.Error(w, "bad since", 400); return }
			since = time.Now().Add(-dur)
		}
		v, err := s.store.Stats(since); if err != nil { http.Error(w, err.Error(), 500); return }
		json.NewEncoder(w).Encode(v)
	case rest == "gpu-history" && r.Method == http.MethodGet:
		machine := r.URL.Query().Get("machine")
		if machine == "" { http.Error(w, "machine required", 400); return }
		since := time.Now().Add(-time.Hour)
		if d := r.URL.Query().Get("since"); d != "" {
			if dur, err := time.ParseDuration(d); err == nil { since = time.Now().Add(-dur) }
		}
		v, err := s.store.GPUHistory(machine, since, 120); if err != nil { http.Error(w, err.Error(), 500); return }
		json.NewEncoder(w).Encode(v)
	case rest == "recent" && r.Method == http.MethodGet:
		v, err := s.store.Recent(50); if err != nil { http.Error(w, err.Error(), 500); return }
		json.NewEncoder(w).Encode(v)
	case rest == "start" && r.Method == http.MethodPost:
		var req struct{ Backend, Model string }; if err := json.NewDecoder(r.Body).Decode(&req); err != nil { http.Error(w, "bad json", 400); return }
		b := s.cfg.Backend(req.Backend)
		if b == nil && req.Backend != "" && s.cfg.Machine(req.Backend) != nil && req.Model != "" {
			// --gpu <machine>: pick the backend on that machine for this model.
			if lm := s.cfg.Logical(req.Model); lm != nil {
				for _, id := range lm.Backends { if bb := s.cfg.Backend(id); bb != nil && bb.Machine == req.Backend { b = bb; break } }
			}
			if b == nil { for i := range s.cfg.Backends { if s.cfg.Backends[i].Machine == req.Backend && s.cfg.Backends[i].Model == req.Model { b = &s.cfg.Backends[i] } } }
		}
		if b == nil && req.Model != "" {
			if lm := s.cfg.Logical(req.Model); lm != nil && len(lm.Backends) > 0 { b = s.cfg.Backend(lm.Backends[0]) }
			if b == nil { for i := range s.cfg.Backends { if s.cfg.Backends[i].Model == req.Model { b = &s.cfg.Backends[i] } } }
		}
		if b == nil { http.Error(w, "unknown backend/model", 404); return }
		if st := s.State(b.ID); st.Loaded { json.NewEncoder(w).Encode(map[string]any{"ok": true, "already_loaded": true, "load_ms": st.LastLoadMs}); return }
		if err := s.StartBackend(r.Context(), b); err != nil { http.Error(w, err.Error(), 409); return }
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "already_loaded": false, "load_ms": s.State(b.ID).LastLoadMs})
	case rest == "stop" && r.Method == http.MethodPost:
		var req struct{ Backend, Machine string }; if err := json.NewDecoder(r.Body).Decode(&req); err != nil { http.Error(w, "bad json", 400); return }
		if req.Machine != "" {
			if s.cfg.Machine(req.Machine) == nil { http.Error(w, "unknown machine", 404); return }
			var errs []error
			for i := range s.cfg.Backends { if s.cfg.Backends[i].Machine == req.Machine { if err := s.StopBackend(&s.cfg.Backends[i], true); err != nil { errs = append(errs, fmt.Errorf("%s: %w", s.cfg.Backends[i].ID, err)) } } }
			if err := errors.Join(errs...); err != nil { http.Error(w, err.Error(), 409); return }
		} else if b := s.cfg.Backend(req.Backend); b != nil {
			if err := s.StopBackend(b, true); err != nil { http.Error(w, err.Error(), 409); return }
		} else { http.Error(w, "unknown backend", 404); return }
		w.Write([]byte(`{"ok":true}`))
	case rest == "restart" && r.Method == http.MethodPost:
		var req struct{ Backend, Machine string }; if err := json.NewDecoder(r.Body).Decode(&req); err != nil { http.Error(w, "bad json", 400); return }
		if req.Machine != "" {
			if s.cfg.Machine(req.Machine) == nil { http.Error(w, "unknown machine", 404); return }
			var errs []error
			for i := range s.cfg.Backends {
				if s.cfg.Backends[i].Machine != req.Machine { continue }
				if err := s.StopBackend(&s.cfg.Backends[i], false); err != nil { errs = append(errs, fmt.Errorf("%s stop: %w", s.cfg.Backends[i].ID, err)); continue }
				if err := s.StartBackend(r.Context(), &s.cfg.Backends[i]); err != nil { errs = append(errs, fmt.Errorf("%s start: %w", s.cfg.Backends[i].ID, err)) }
			}
			if err := errors.Join(errs...); err != nil { http.Error(w, err.Error(), 409); return }
		} else if b := s.cfg.Backend(req.Backend); b != nil {
			if err := s.StopBackend(b, false); err != nil { http.Error(w, err.Error(), 409); return }
			if err := s.StartBackend(r.Context(), b); err != nil { http.Error(w, err.Error(), 409); return }
		} else { http.Error(w, "unknown backend", 404); return }
		w.Write([]byte(`{"ok":true}`))
	case rest == "gaming" && r.Method == http.MethodPost:
		if err := s.GamingMode(r.Context()); err != nil { http.Error(w, err.Error(), 409); return }
		w.Write([]byte(`{"ok":true,"mode":"gaming"}`))
	case rest == "work" && r.Method == http.MethodPost:
		if err := s.WorkMode(r.Context()); err != nil { http.Error(w, err.Error(), 409); return }
		w.Write([]byte(`{"ok":true,"mode":"work"}`))
	case rest == "reserve" && r.Method == http.MethodPost:
		var req struct{ Machine, Holder string }; if err := json.NewDecoder(r.Body).Decode(&req); err != nil { http.Error(w, "bad json", 400); return }
		if s.cfg.Machine(req.Machine) == nil || req.Holder == "" { http.Error(w, "unknown machine or missing holder", 400); return }
		s.mu.Lock(); s.reservations[req.Machine] = req.Holder; s.mu.Unlock()
		w.Write([]byte(`{"ok":true}`))
	case rest == "release" && r.Method == http.MethodPost:
		var req struct{ Machine string }; if err := json.NewDecoder(r.Body).Decode(&req); err != nil { http.Error(w, "bad json", 400); return }
		if s.cfg.Machine(req.Machine) == nil { http.Error(w, "unknown machine", 404); return }
		s.mu.Lock(); delete(s.reservations, req.Machine); s.mu.Unlock()
		w.Write([]byte(`{"ok":true}`))
	case rest == "keys" && r.Method == http.MethodGet:
		s.mu.Lock(); defer s.mu.Unlock()
		var out []map[string]any
		for _, k := range s.cfg.Keys { out = append(out, map[string]any{"name": k.Name, "policy": k.Policy, "models": k.Models, "rate_per_min": k.RatePerMin}) }
		json.NewEncoder(w).Encode(out)
	case rest == "keys" && r.Method == http.MethodPost:
		var req struct{ Name, Key, Policy string; Models []string `json:"models"`; RatePerMin int `json:"rate_per_min"` }; if err := json.NewDecoder(r.Body).Decode(&req); err != nil { http.Error(w, "bad json", 400); return }
		if req.Name == "" { http.Error(w, "name required", 400); return }
		if req.Key == "" { req.Key = "gw-" + randomHex(24) } // server-generated; shown once below
		s.mu.Lock()
		for _, k := range s.cfg.Keys { if k.Name == req.Name { s.mu.Unlock(); http.Error(w, "key name already exists", 409); return } }
		for _, m := range req.Models { if s.cfg.Logical(m) == nil { s.mu.Unlock(); http.Error(w, "unknown model: "+m, 400); return } }
		if err := s.store.UpsertKey(store.APIKeyRecord{Name: req.Name, Hash: config.HashKey(req.Key), Policy: req.Policy, Models: req.Models, RatePerMin: req.RatePerMin}); err != nil { s.mu.Unlock(); http.Error(w, "store key: "+err.Error(), 500); return }
		s.cfg.Keys = append(s.cfg.Keys, config.APIKey{Name: req.Name, Hash: config.HashKey(req.Key), Policy: req.Policy, Models: req.Models, RatePerMin: req.RatePerMin})
		s.mu.Unlock()
		json.NewEncoder(w).Encode(map[string]string{"name": req.Name, "key": req.Key})
	case rest == "keys" && r.Method == http.MethodDelete:
		name := r.URL.Query().Get("name")
		s.mu.Lock()
		found, err := s.store.DeleteKey(name); if err != nil { s.mu.Unlock(); http.Error(w, "store key: "+err.Error(), 500); return }
		if found { kept := s.cfg.Keys[:0]; for _, k := range s.cfg.Keys { if k.Name != name { kept = append(kept, k) } }; s.cfg.Keys = kept }
		s.mu.Unlock()
		if !found { http.Error(w, "unknown key", 404); return }
		w.Write([]byte(`{"ok":true}`))
	case rest == "keys/rotate" && r.Method == http.MethodPost:
		var req struct{ Name string }; if err := json.NewDecoder(r.Body).Decode(&req); err != nil { http.Error(w, "bad json", 400); return }
		newKey := "gw-" + randomHex(24)
		s.mu.Lock(); found := false
		for i := range s.cfg.Keys { if s.cfg.Keys[i].Name == req.Name {
			if err := s.store.UpsertKey(store.APIKeyRecord{Name: req.Name, Hash: config.HashKey(newKey), Policy: s.cfg.Keys[i].Policy, Models: s.cfg.Keys[i].Models, RatePerMin: s.cfg.Keys[i].RatePerMin}); err != nil { s.mu.Unlock(); http.Error(w, "store key: "+err.Error(), 500); return }
			s.cfg.Keys[i].Hash = config.HashKey(newKey); found = true } }
		s.mu.Unlock()
		if !found { http.Error(w, "unknown key", 404); return }
		json.NewEncoder(w).Encode(map[string]string{"name": req.Name, "key": newKey})
	case rest == "reload" && r.Method == http.MethodPost:
		if err := s.Reload(); err != nil { http.Error(w, err.Error(), 400); return }
		w.Write([]byte(`{"ok":true}`))
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	st, _ := s.store.Stats(time.Time{}) // all-time averages; nil-safe below
	s.metricsMu.Lock(); defer s.metricsMu.Unlock()
	fmt.Fprintf(w, "# HELP llm_requests_total Total requests\nllm_requests_total %d\n# HELP llm_requests_errors Total errors\nllm_requests_errors %d\n# HELP llm_active_requests Active requests\nllm_active_requests %d\n# HELP llm_tokens_total Tokens by direction\nllm_tokens_total{direction=\"input\"} %d\nllm_tokens_total{direction=\"output\"} %d\n# HELP llm_avg_tokens_per_second Mean decode tok/s over requests with usage\nllm_avg_tokens_per_second %v\n# HELP llm_avg_duration_ms Mean request duration\nllm_avg_duration_ms %v\n# HELP llm_avg_ttfb_ms Mean time to first byte\nllm_avg_ttfb_ms %v\n# HELP llm_agent_online Agent liveness (1=polled successfully within 45s)\n", s.metrics.reqTotal, s.metrics.reqErr, s.metrics.active, s.metrics.tokensIn, s.metrics.tokensOut, st["avg_tps"], st["avg_duration_ms"], st["avg_ttfb_ms"])
	s.mu.Lock(); defer s.mu.Unlock()
	for _, m := range s.cfg.Machines {
		if m.AgentURL == "" { continue }
		on := 0
		if a, ok := s.agents[m.ID]; ok && a.pollOK && !a.LastSeen.IsZero() && time.Since(a.LastSeen) <= agentStaleAfter { on = 1 }
		fmt.Fprintf(w, "llm_agent_online{machine=%q} %d\n", m.ID, on)
	}
}

func runSystemctl(args ...string) error { return execSystemctl(args...) }
