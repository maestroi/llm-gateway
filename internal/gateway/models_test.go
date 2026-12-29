package gateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"llmgateway/internal/config"
)

// Every configured model stays listed; only one that answers now is ready.
func TestModelsSayWhetherTheyAreReady(t *testing.T) {
	be := mockBackend(t)
	s := testServer(t, be.URL)
	h := s.InferenceHandler()
	call := func(method, path, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer secret-key")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	check := func(when string, want bool) {
		t.Helper()
		var list struct{ Data []struct{ ID string; Ready *bool } }
		if err := json.Unmarshal(call("GET", "/v1/models", "").Body.Bytes(), &list); err != nil { t.Fatal(err) }
		if len(list.Data) != 2 { t.Fatalf("%s: %d models listed, want glimmer and glimmer15", when, len(list.Data)) }
		for _, m := range list.Data {
			if m.Ready == nil || *m.Ready != want { t.Errorf("%s: %s ready %v, want %v", when, m.ID, m.Ready, want) }
			ok := call("POST", "/v1/chat/completions", `{"model":"`+m.ID+`","messages":[]}`).Code == http.StatusOK
			if ok != want { t.Errorf("%s: %s answers %v, but the list says %v", when, m.ID, ok, want) }
		}
	}
	check("backend on", true)
	s.mu.Lock(); s.cfg.Machines[0].Maintenance = true; s.mu.Unlock()
	check("maintenance", false)
	s.mu.Lock(); s.cfg.Machines[0].Maintenance = false; s.cfg.Backends[0].Model = "other"; s.mu.Unlock()
	s.ProbeAll()
	s.mu.Lock(); s.cfg.Backends[0].Model = "glimmer15"; s.mu.Unlock()
	check("another model loaded", false)
	s.ProbeAll()
	check("back", true)
	be.Close()
	s.ProbeAll()
	check("backend off", false)
}

func TestKeyKeepsToItsModelsAndAgentTokensStayInside(t *testing.T) {
	be := mockBackend(t)
	defer be.Close()
	s := testServer(t, be.URL)
	s.cfg.Keys = append(s.cfg.Keys, config.APIKey{Name: "village", Hash: config.HashKey("v"), Models: []string{"glimmer"}})
	s.cfg.Machines[0].AgentToken = "agent-secret"
	call := func(h http.Handler, key, method, path, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+key)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	for model, want := range map[string]int{"glimmer": 200, "4090:glimmer": 200, "glimmer15": 403, "4090:glimmer15": 403, "nothing": 403} {
		if got := call(s.InferenceHandler(), "v", "POST", "/v1/chat/completions", `{"model":"`+model+`","messages":[]}`).Code; got != want { t.Errorf("%s: %d, want %d", model, got, want) }
	}
	if l := call(s.InferenceHandler(), "v", "GET", "/v1/models", "").Body.String(); !strings.Contains(l, `"glimmer"`) || strings.Contains(l, "glimmer15") { t.Errorf("the key sees %s", l) }
	if st := call(s.ManagementHandler(), "admin", "GET", "/admin/status", ""); st.Code != 200 || strings.Contains(st.Body.String(), "agent-secret") { t.Errorf("status %d shows an agent token", st.Code) }
	if _, err := config.Load("../../config.example.json"); err == nil || !strings.Contains(err.Error(), "example key") { t.Errorf("the public example keys were accepted: %v", err) }
}
