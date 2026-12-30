package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadWarnsButStartsAgentBackendWithoutUnitOrAction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	data := `{"admin_token":"x","machines":[{"id":"xtx","kind":"amd","agent_url":"http://xtx:8102","agent_token":"t"}],
		"backends":[{"id":"glimmer-xtx","machine":"xtx","model":"glimmer15","port":8002}]}`
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil { t.Fatal(err) }
	if _, err := Load(path); err != nil { t.Fatalf("bad backend must not stop the gateway: %v", err) }
}
