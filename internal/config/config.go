package config

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"slices"
	"strings"
)

type Backend struct {
	ID          string   `json:"id"`
	Machine     string   `json:"machine"`
	Model       string   `json:"model"` // backend model id as served
	Aliases     []string `json:"aliases,omitempty"`
	Unit        string   `json:"unit,omitempty"` // systemd unit on agent (no .service)
	AgentAction string   `json:"agent_action,omitempty"` // xtx-model subcommand
	Port        int      `json:"port"`
	Context     int      `json:"context,omitempty"`
	MaxActive   int      `json:"max_active,omitempty"`
	QueueDepth  int      `json:"queue_depth,omitempty"`
	AutoLoad    bool     `json:"auto_load,omitempty"`
	IdleUnloadS int      `json:"idle_unload_seconds,omitempty"`
}

type Machine struct {
	ID        string `json:"id"`
	Name      string `json:"name,omitempty"`
	Kind      string `json:"kind"` // nvidia | amd | mock
	AgentURL  string `json:"agent_url,omitempty"`
	AgentToken string `json:"agent_token,omitempty"`
	DirectURL string `json:"direct_url,omitempty"` // if no agent: base URL of backend host
	GPUWatts  float64 `json:"gpu_watts,omitempty"` // estimate fallback
	Maintenance bool `json:"maintenance,omitempty"`
	IdleFallback string `json:"idle_fallback,omitempty"` // backend id to switch to when the machine goes idle
	IdleFallbackS int `json:"idle_fallback_seconds,omitempty"`
}

type LogicalModel struct {
	Name      string   `json:"name"`
	Backends  []string `json:"backends"` // backend ids, preference order
	Context   int      `json:"context,omitempty"`
}

type APIKey struct {
	Name   string `json:"name"`
	Key    string `json:"key"` // plaintext only in config file; hashed at load
	Hash   string `json:"-"`   // sha256 hex
	Policy string `json:"policy,omitempty"`
	Models []string `json:"models,omitempty"` // empty = all
	RatePerMin int `json:"rate_per_min,omitempty"` // 0 = unlimited
}

// Allows: the key may ask for a model by this name. The names are those of /v1/models: a backend's own model name is
// another name than the logical one, so a key that may use both lists both.
func (k APIKey) Allows(model string) bool { return len(k.Models) == 0 || slices.Contains(k.Models, model) }

// MarshalJSON leaves the agent token out: the admin API shows machines, never what opens their agents.
func (m Machine) MarshalJSON() ([]byte, error) {
	type plain Machine
	m.AgentToken = ""
	return json.Marshal(plain(m))
}

type Config struct {
	InferenceAddr string  `json:"inference_addr"`
	ManagementAddr string `json:"management_addr"`
	AdminToken    string `json:"admin_token"`
	DBPath        string `json:"db_path"`
	MaxBodyBytes  int64  `json:"max_body_bytes"`
	QueueTimeoutS int    `json:"queue_timeout_seconds"`
	UpstreamTimeoutS int `json:"upstream_timeout_seconds"`
	PricePerKWh   float64 `json:"price_per_kwh"`
	GamingMachine string  `json:"gaming_machine,omitempty"` // machine drained by gaming mode (default "4090")
	DrainTimeoutS int     `json:"drain_timeout_seconds,omitempty"` // default 60
	AlertWebhook  string  `json:"alert_webhook,omitempty"` // POST JSON on agent/backend loss; empty = off
	RetentionDays int     `json:"retention_days,omitempty"` // prune requests/gpu_samples older than this (default 30)
	Machines      []Machine      `json:"machines"`
	Backends      []Backend      `json:"backends"`
	Models        []LogicalModel `json:"models"`
	Keys          []APIKey       `json:"keys"`
}

func (c *Config) Machine(id string) *Machine {
	for i := range c.Machines { if c.Machines[i].ID == id { return &c.Machines[i] } }
	return nil
}
func (c *Config) Backend(id string) *Backend {
	for i := range c.Backends { if c.Backends[i].ID == id { return &c.Backends[i] } }
	return nil
}
func (c *Config) Logical(name string) *LogicalModel {
	for i := range c.Models { if c.Models[i].Name == name { return &c.Models[i] } }
	return nil
}
func (c *Config) BaseURL(b *Backend) string {
	if m := c.Machine(b.Machine); m != nil && m.DirectURL != "" {
		return strings.TrimRight(m.DirectURL, "/")
	}
	// Agent-hosted backends are reached via the agent's proxy endpoint.
	if m := c.Machine(b.Machine); m != nil && m.AgentURL != "" {
		return strings.TrimRight(m.AgentURL, "/") + "/proxy/" + b.ID
	}
	return fmt.Sprintf("http://127.0.0.1:%d", b.Port)
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil { return nil, err }
	var c Config
	if err := json.Unmarshal(data, &c); err != nil { return nil, err }
	if c.InferenceAddr == "" { c.InferenceAddr = ":8100" }
	if c.ManagementAddr == "" { c.ManagementAddr = "127.0.0.1:8101" }
	if c.DBPath == "" { c.DBPath = "gateway.db" }
	if c.MaxBodyBytes == 0 { c.MaxBodyBytes = 32 << 20 }
	if c.QueueTimeoutS == 0 { c.QueueTimeoutS = 120 }
	if c.UpstreamTimeoutS == 0 { c.UpstreamTimeoutS = 3600 }
	if c.PricePerKWh == 0 { c.PricePerKWh = 0.30 }
	if c.GamingMachine == "" { c.GamingMachine = "4090" }
	if c.DrainTimeoutS == 0 { c.DrainTimeoutS = 60 }
	if c.RetentionDays == 0 { c.RetentionDays = 30 }
	// the values of config.example.json are public
	secrets := []string{c.AdminToken}
	for _, m := range c.Machines { secrets = append(secrets, m.AgentToken) }
	for _, k := range c.Keys { secrets = append(secrets, k.Key) }
	for _, v := range secrets {
		if strings.HasPrefix(v, "CHANGE-ME") { return nil, fmt.Errorf("%s still holds an example key (CHANGE-ME...): set your own", path) }
	}
	for i := range c.Keys {
		if c.Keys[i].Key != "" { c.Keys[i].Hash = HashKey(c.Keys[i].Key) }
	}
	for _, b := range c.Backends {
		if m := c.Machine(b.Machine); m != nil && m.AgentURL != "" && b.Unit == "" && b.AgentAction == "" {
			// Warn, don't refuse to start: a bad backend must not take the
			// whole gateway down (it did, 2026-12-30). stopLocked errors
			// clearly if a switch ever touches it.
			log.Printf("config: backend %s: agent_url set but neither unit nor agent_action given", b.ID)
		}
	}
	return &c, nil
}

func HashKey(k string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(k))) }
