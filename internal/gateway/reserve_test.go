package gateway

import (
	"strings"
	"testing"
)

func TestReservationHolderOnly(t *testing.T) {
	s, be4090, beXTX, _, _ := newRegEnv(t)
	be4090.set(true, "glimmer15"); beXTX.set(true, "glimmer15")
	s.ProbeAll()
	s.mu.Lock(); s.reservations["4090"] = "openloop"; s.mu.Unlock()

	if _, _, err := s.pickBackend("glimmer", "4090", "", 0, nil, "opencode"); err == nil {
		t.Fatal("non-holder must not route to reserved machine")
	}
	b, dec, err := s.pickBackend("glimmer", "4090", "", 0, nil, "openloop")
	if err != nil || b.ID != "glimmer-4090" { t.Fatalf("holder should route to reserved machine: %v %v", b, err) }
	if !strings.HasPrefix(dec, "pinned:4090,") { t.Fatalf("pinned decision: %q", dec) }
	_, dec, _ = s.pickBackend("glimmer", "", "sess-1", 0, nil, "opencode")
	s.mu.Lock(); s.affinity["sess-1"] = "glimmer-xtx"; s.mu.Unlock()
	_, dec, _ = s.pickBackend("glimmer", "", "sess-1", 0, nil, "opencode")
	if !strings.HasPrefix(dec, "affinity,") { t.Fatalf("affinity decision: %q", dec) }
	// Unpinned: other apps still get the unreserved XTX.
	b, _, err = s.pickBackend("glimmer", "", "", 0, nil, "opencode")
	if err != nil || b.ID != "glimmer-xtx" { t.Fatalf("non-holder should fall back to XTX: %v %v", b, err) }
}
