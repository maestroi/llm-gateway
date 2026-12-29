package agent

import (
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// Config: allowlist only. Units = systemd user units; XTX = xtx-model subcommands.
// XTXStopUnits are the fixed inference units stopped by the "xtx-stop" action
// (xtx-model itself has no stop subcommand; it only switches models).
type Config struct {
	Addr         string            `json:"addr"`
	Token        string            `json:"token"`
	Machine      string            `json:"machine"`
	Units        []string          `json:"units"`
	XTX          []string          `json:"xtx_commands"` // allowed xtx-model subcommands
	XTXBin       string            `json:"xtx_bin"`      // default /usr/local/bin/xtx-model
	XTXStopUnits []string          `json:"xtx_stop_units"`
	Mock         bool              `json:"mock"`
	MockModels   map[string]string `json:"mock_models"`
}

var defaultXTXStopUnits = []string{"crimson-api.socket", "crimson-api.service", "crimson-xtx.service", "xtx-players.service", "xtx-glimmer.service"}

type Agent struct {
	cfg Config
	mu  sync.Mutex
	mock map[string]bool // key -> running
	cmds []string        // recorded commands (mock mode, for tests/observability)
}

func New(cfg Config) *Agent {
	if cfg.XTXBin == "" { cfg.XTXBin = "/usr/local/bin/xtx-model" }
	if len(cfg.XTXStopUnits) == 0 { cfg.XTXStopUnits = defaultXTXStopUnits }
	return &Agent{cfg: cfg, mock: map[string]bool{}}
}

// Recorded returns a copy of commands executed in mock mode.
func (a *Agent) Recorded() []string { a.mu.Lock(); defer a.mu.Unlock(); return append([]string(nil), a.cmds...) }

func (a *Agent) auth(r *http.Request) bool {
	if a.cfg.Token == "" { return false }
	tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	return subtle.ConstantTimeCompare([]byte(tok), []byte(a.cfg.Token)) == 1
}

func (a *Agent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"status":"ok"}`)) })
	mux.HandleFunc("/admin/action", func(w http.ResponseWriter, r *http.Request) {
		if !a.auth(r) { http.Error(w, "unauthorized", 401); return }
		var req struct{ Action, Target string }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil { http.Error(w, "bad json", 400); return }
		if err := a.do(req.Action, req.Target); err != nil { http.Error(w, err.Error(), 403); return }
		w.Write([]byte(`{"ok":true}`))
	})
	mux.HandleFunc("/gpu", func(w http.ResponseWriter, r *http.Request) {
		if !a.auth(r) { http.Error(w, "unauthorized", 401); return }
		json.NewEncoder(w).Encode(a.gpu())
	})
	mux.HandleFunc("/proxy/", func(w http.ResponseWriter, r *http.Request) {
		if !a.auth(r) { http.Error(w, "unauthorized", 401); return }
		http.Error(w, "use direct_url for backend traffic; agent handles lifecycle only", http.StatusNotImplemented)
	})
	return mux
}

func (a *Agent) record(cmd string) {
	a.mu.Lock(); a.cmds = append(a.cmds, cmd); a.mu.Unlock()
}

func (a *Agent) do(action, target string) error {
	// Allowlist enforced in every mode, including mock.
	switch action {
	case "start", "stop", "restart":
		for _, u := range a.cfg.Units { if u == target { goto allowed } }
		return fmt.Errorf("unit %q not allowlisted", target)
	case "xtx":
		for _, c := range a.cfg.XTX { if c == target { goto allowed } }
		return fmt.Errorf("xtx command %q not allowlisted", target)
	case "xtx-stop":
		// Fixed unit list only; target is ignored (never used as a command).
		goto allowed
	default:
		return fmt.Errorf("unknown action %q", action)
	}
allowed:
	if a.cfg.Mock {
		a.mu.Lock()
		switch action {
		case "start", "xtx", "restart":
			a.mock[target] = true
			a.cmds = append(a.cmds, action+" "+target)
		case "stop":
			a.mock[target] = false
			a.cmds = append(a.cmds, action+" "+target)
		case "xtx-stop":
			for k := range a.mock { a.mock[k] = false }
			a.cmds = append(a.cmds, "xtx-stop "+strings.Join(a.cfg.XTXStopUnits, ","))
		}
		a.mu.Unlock()
		return nil
	}
	switch action {
	case "start", "stop", "restart":
		return exec.Command("systemctl", "--user", action, target+".service").Run()
	case "xtx":
		return exec.Command(a.cfg.XTXBin, target).Run()
	case "xtx-stop":
		for _, u := range a.cfg.XTXStopUnits {
			if err := exec.Command("systemctl", "stop", u).Run(); err != nil {
				return fmt.Errorf("xtx-stop %s: %w", u, err)
			}
		}
		return nil
	}
	return fmt.Errorf("unknown action %q", action)
}

func (a *Agent) gpu() map[string]any {
	out := map[string]any{"machine": a.cfg.Machine, "ts": time.Now().Format(time.RFC3339), "source": "unavailable"}
	if a.cfg.Mock { return out }
	if o, err := exec.Command("nvidia-smi", "--query-gpu=name,memory.used,memory.total,utilization.gpu,temperature.gpu,power.draw", "--format=csv,noheader,nounits").Output(); err == nil {
		f := strings.Split(strings.TrimSpace(string(o)), ",")
		if len(f) == 6 {
			out["name"] = strings.TrimSpace(f[0]); out["mem_used_mb"], _ = atoi(f[1]); out["mem_total_mb"], _ = atoi(f[2])
			out["util"], _ = atoi(f[3]); out["temp_c"], _ = atoi(f[4]); out["watts"], _ = atof(f[5]); out["source"] = "nvidia-smi"
			return out
		}
	}
	if o, err := exec.Command("rocm-smi", "--showmeminfo", "vram", "--showuse", "--showtemp", "--showpower").Output(); err == nil {
		if g := parseRocmSmi(string(o)); g != nil { return g }
	}
	return out
}

// parseRocmSmi extracts GPU[0] fields from rocm-smi output; nil if VRAM total missing.
func parseRocmSmi(s string) map[string]any {
	num := func(marker string) (float64, bool) {
		i := strings.Index(s, marker); if i < 0 { return 0, false }
		rest := strings.TrimLeft(s[i+len(marker):], " \t"); j := 0
		for j < len(rest) && (rest[j] >= '0' && rest[j] <= '9' || rest[j] == '.') { j++ }
		v, err := atof(rest[:j]); return v, err == nil
	}
	total, ok := num("VRAM Total Memory (B):"); if !ok { return nil }
	out := map[string]any{"name": "AMD GPU", "mem_total_mb": int(total / 1048576), "source": "rocm-smi"}
	if v, ok := num("VRAM Total Used Memory (B):"); ok { out["mem_used_mb"] = int(v / 1048576) }
	if v, ok := num("GPU use (%):"); ok { out["util"] = int(v) }
	if v, ok := num("Temperature (Sensor edge) (C):"); ok { out["temp_c"] = int(v) }
	if v, ok := num("Average Graphics Package Power (W):"); ok { out["watts"] = v }
	return out
}
func atoi(s string) (int, error) { var v int; _, e := fmt.Sscanf(strings.TrimSpace(s), "%d", &v); return v, e }
func atof(s string) (float64, error) { var v float64; _, e := fmt.Sscanf(strings.TrimSpace(s), "%f", &v); return v, e }
