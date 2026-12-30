package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadRejectsAgentBackendWithoutUnitOrAction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	data := `{"admin_token":"x","machines":[{"id":"xtx","kind":"amd","agent_url":"http://xtx:8102","agent_token":"t"}],
		"backends":[{"id":"glimmer-xtx","machine":"xtx","model":"glimmer15","port":8002}]}`
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil { t.Fatal(err) }
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "glimmer-xtx") {
		t.Fatalf("want agent_action error for glimmer-xtx, got %v", err)
	}
}
