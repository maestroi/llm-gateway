// llm — gateway CLI. Talks to the management API only; never touches systemd directly.
// Install as e.g. ~/.local/bin/llm-gateway (do not overwrite the existing llm during dev).
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
)

var mgmt = flag.String("mgmt", envOr("LLM_GATEWAY_MGMT", "http://127.0.0.1:8101"), "management URL")
var token = flag.String("token", envOr("LLM_GATEWAY_TOKEN", ""), "admin token")

func envOr(k, d string) string { if v := os.Getenv(k); v != "" { return v }; return d }

// sanitizeToken forgives pasting the whole config.json / a quoted value as the token.
func sanitizeToken(t string) string {
	t = strings.TrimSpace(strings.Trim(t, `"'`))
	if strings.HasPrefix(t, "{") {
		var c struct{ AdminToken string `json:"admin_token"` }
		if json.Unmarshal([]byte(t), &c) == nil && c.AdminToken != "" { return c.AdminToken }
	}
	if f := strings.Fields(t); len(f) > 0 { t = f[0] }
	return strings.Trim(t, `"'`)
}

func call(method, path string, body any) (string, error) {
	var rdr io.Reader
	if body != nil { b, _ := json.Marshal(body); rdr = bytes.NewReader(b) }
	req, _ := http.NewRequest(method, *mgmt+path, rdr)
	req.Header.Set("Authorization", "Bearer "+*token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil { return "", err }
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 { return string(data), fmt.Errorf("%s %s -> %d: %s", method, path, resp.StatusCode, data) }
	return string(data), nil
}

// defaultToken reads admin_token from the gateway config when no token was
// given via -token / LLM_GATEWAY_TOKEN, so `llm-gateway status` just works.
func defaultToken() string {
	paths := []string{}
	if p := os.Getenv("LLM_GATEWAY_CONFIG"); p != "" { paths = append(paths, p) }
	if home, err := os.UserHomeDir(); err == nil {
		paths = append(paths, home+"/.config/llm-gateway/gateway.json", home+"/.config/llm-gateway/config.json")
	}
	paths = append(paths, "config.json")
	for _, p := range paths {
		b, err := os.ReadFile(p); if err != nil { continue }
		var c struct{ AdminToken string `json:"admin_token"` }
		if json.Unmarshal(b, &c) == nil && c.AdminToken != "" { return c.AdminToken }
	}
	return ""
}

func main() {
	flag.Parse()
	*token = sanitizeToken(*token)
	if *token == "" { *token = defaultToken() }
	args := flag.Args()
	if len(args) == 0 { usage(); os.Exit(2) }
	var err error
	var out string
	switch args[0] {
	case "status":
		out, err = call("GET", "/admin/status", nil); fmt.Println(out)
	case "models":
		out, err = call("GET", "/admin/status", nil); fmt.Println(out)
	case "start":
		if len(args) < 2 { err = fmt.Errorf("usage: llm start <model> [--gpu <machine>]"); break }
		body := map[string]string{"model": args[1]}
		for i := 2; i < len(args)-1; i++ { if args[i] == "--gpu" { body["backend"] = args[i+1] } }
		_, err = call("POST", "/admin/start", body); if err == nil { fmt.Println("started", args[1]) }
	case "stop":
		if len(args) < 2 { err = fmt.Errorf("usage: llm stop <backend|machine|all>"); break }
		if args[1] == "all" {
			_, err = call("POST", "/admin/stop", map[string]string{"machine": "4090"})
			_, _ = call("POST", "/admin/stop", map[string]string{"machine": "xtx"})
		} else { _, err = call("POST", "/admin/stop", map[string]string{"backend": args[1]}); if err == nil { fmt.Println("stopped", args[1]) } }
	case "restart":
		if len(args) < 2 { err = fmt.Errorf("usage: llm restart <backend|machine>"); break }
		// Backend first; only fall back to machine-wide restart if the arg is not a backend.
		_, err = call("POST", "/admin/restart", map[string]string{"backend": args[1]})
		if err != nil && strings.Contains(err.Error(), "404") { _, err = call("POST", "/admin/restart", map[string]string{"machine": args[1]}) }
		if err == nil { fmt.Println("restarted", args[1]) }
	case "gaming":
		_, err = call("POST", "/admin/gaming", map[string]string{}); if err == nil { fmt.Println("gaming mode: 4090 drained") }
	case "work":
		_, err = call("POST", "/admin/work", map[string]string{}); if err == nil { fmt.Println("work mode: restoring model") }
	case "reserve":
		if len(args) < 3 { err = fmt.Errorf("usage: llm reserve <machine> <holder>"); break }
		_, err = call("POST", "/admin/reserve", map[string]string{"machine": args[1], "holder": args[2]}); if err == nil { fmt.Println("reserved", args[1], "for", args[2]) }
	case "release":
		if len(args) < 2 { err = fmt.Errorf("usage: llm release <machine>"); break }
		_, err = call("POST", "/admin/release", map[string]string{"machine": args[1]}); if err == nil { fmt.Println("released", args[1]) }
	case "queue":
		out, err = call("GET", "/admin/status", nil); fmt.Println(out)
	case "stats":
		out, err = call("GET", "/admin/stats", nil); fmt.Println(out)
	case "routes":
		out, err = call("GET", "/admin/recent", nil); fmt.Println(out)
	case "help", "-h", "--help":
		usage()
	default:
		err = fmt.Errorf("unknown command %q", args[0])
	}
	if err != nil { fmt.Fprintln(os.Stderr, "llm:", err); os.Exit(1) }
}

func usage() {
	fmt.Println(strings.Join([]string{
		"llm status | models | queue | stats | routes",
		"llm start <model> [--gpu <machine>]",
		"llm stop <backend|machine|all> | restart <backend|machine>",
		"llm gaming | work | reserve <machine> <holder> | release <machine>",
	}, "\n"))
}
