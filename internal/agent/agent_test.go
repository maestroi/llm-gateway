package agent

import (
	"strings"
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAllowlist(t *testing.T) {
	a := New(Config{Token: "tok", Units: []string{"glimmer-solo"}, XTX: []string{"glimmer"}, Mock: true})
	srv := httptest.NewServer(a.Handler()); defer srv.Close()
	do := func(action, target string) int {
		req, _ := http.NewRequest("POST", srv.URL+"/admin/action", bytes.NewBufferString(`{"action":"`+action+`","target":"`+target+`"}`))
		req.Header.Set("Authorization", "Bearer tok")
		resp, err := srv.Client().Do(req)
		if err != nil { t.Fatal(err) }
		defer resp.Body.Close()
		return resp.StatusCode
	}
	if c := do("start", "glimmer-solo"); c != 200 { t.Fatalf("allowlisted start: %d", c) }
	if c := do("start", "evil-unit"); c != 403 { t.Fatalf("non-allowlisted should be 403, got %d", c) }
	if c := do("xtx", "rm -rf /"); c != 403 { t.Fatalf("xtx injection should be 403, got %d", c) }
}

func TestParseRocmSmi(t *testing.T) {
	g := parseRocmSmi("GPU[0]\t\t: Temperature (Sensor edge) (C): 50.0\nGPU[0]\t\t: Average Graphics Package Power (W): 63.0\nGPU[0]\t\t: GPU use (%): 0\nGPU[0]\t\t: VRAM Total Memory (B): 25753026560\nGPU[0]\t\t: VRAM Total Used Memory (B): 19775008768\n")
	if g == nil || g["mem_total_mb"] != 24560 || g["mem_used_mb"] != 18858 || g["temp_c"] != 50 || g["watts"] != 63.0 || g["source"] != "rocm-smi" {
		t.Fatalf("bad parse: %v", g)
	}
	if parseRocmSmi("no gpu here") != nil { t.Fatal("expected nil without VRAM total") }
}

func TestXTXStopRecordsAndClears(t *testing.T) {
	a := New(Config{Token: "tok", XTX: []string{"glimmer"}, Mock: true})
	srv := httptest.NewServer(a.Handler()); defer srv.Close()
	do := func(action, target string) int {
		req, _ := http.NewRequest("POST", srv.URL+"/admin/action", bytes.NewBufferString(`{"action":"`+action+`","target":"`+target+`"}`))
		req.Header.Set("Authorization", "Bearer tok")
		resp, err := srv.Client().Do(req)
		if err != nil { t.Fatal(err) }
		defer resp.Body.Close()
		return resp.StatusCode
	}
	if c := do("xtx", "glimmer"); c != 200 { t.Fatalf("xtx start: %d", c) }
	if c := do("xtx-stop", ""); c != 200 { t.Fatalf("xtx-stop: %d", c) }
	rec := a.Recorded()
	if len(rec) != 2 || !strings.HasPrefix(rec[1], "xtx-stop ") { t.Fatalf("want xtx-stop recorded, got %v", rec) }
	if c := do("xtx-stop", "../../etc/passwd"); c != 200 { t.Fatalf("xtx-stop target must be ignored, got %d", c) }
}
