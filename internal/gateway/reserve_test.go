package gateway

import "testing"

func TestReservationHolderOnly(t *testing.T) {
	s, be4090, beXTX, _, _ := newRegEnv(t)
	be4090.set(true, "glimmer15"); beXTX.set(true, "glimmer15")
	s.ProbeAll()
	s.mu.Lock(); s.reservations["4090"] = "openloop"; s.mu.Unlock()

	if _, _, err := s.pickBackend("glimmer", "4090", "", 0, nil, "opencode"); err == nil {
		t.Fatal("non-holder must not route to reserved machine")
	}
	b, _, err := s.pickBackend("glimmer", "4090", "", 0, nil, "openloop")
	if err != nil || b.ID != "glimmer-4090" { t.Fatalf("holder should route to reserved machine: %v %v", b, err) }
	// Unpinned: other apps still get the unreserved XTX.
	b, _, err = s.pickBackend("glimmer", "", "", 0, nil, "opencode")
	if err != nil || b.ID != "glimmer-xtx" { t.Fatalf("non-holder should fall back to XTX: %v %v", b, err) }
}
