package gateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
