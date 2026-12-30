# LLM Gateway

One permanent OpenAI-compatible endpoint (`:8100`) in front of your existing
llama.cpp / muse / seppia backends on the RTX 4090 and RX 7900 XTX, with
routing, lifecycle management, stats, a dashboard, and a CLI. Management on
`:8101`, GPU agents on `:8102`. Existing backend ports (8002/8003) are untouched.

## Quick start (mock, safe)
```sh
go build -o /tmp/opencode/mock ./cmd/mock && /tmp/opencode/mock -addr :18002 -model glimmer15 &
# config with direct_url http://127.0.0.1:18002, then:
go run ./cmd/gateway -config config.json
curl -H 'Authorization: Bearer <key>' http://127.0.0.1:8100/v1/chat/completions \
  -d '{"model":"glimmer","messages":[{"role":"user","content":"hi"}]}'
```

## Architecture
- `cmd/gateway` — inference proxy + management/dashboard/metrics.
- `cmd/agent` — per-GPU host; allowlisted `systemctl --user` / `xtx-model` actions only, no shell.
- `cmd/llm` — CLI against the management API (install as `llm-gateway`; do not overwrite existing `llm`).
- `cmd/mock` — mock OpenAI backend for tests.
- SQLite (`internal/store`) for requests/stats; no prompts or responses stored.
- Routing: logical names (`glimmer`, `qwen4`, …) → loaded+identity-verified backends,
  preferring loaded, low load, GPU preference (`X-GPU` header or `routing` JSON, stripped
  before forwarding), session affinity (`X-Session-Id`). Never substitutes a different model.
  Bounded queues, no retry after streaming starts, switches blocked while active.
- Lifecycle: start/stop/restart via agents, readiness = `/health` + `/v1/models` identity,
  gaming mode drains the 4090, work mode restores it, reservations/maintenance block routing.
- Auth: hashed per-app inference keys, separate admin token, per-agent tokens.

## Is a model there?
`GET /v1/models` always lists every configured model. `"ready": true` on an entry means that a backend for it may take
requests now: it is online, serves exactly that model, and is not stopped, reserved, in maintenance or gaming mode.
A client that has to wait for its model reads that field. Backends are probed every 15 seconds.

## Configuration
See `config.example.json` (matches discovered infra) and `examples/agent-*.json`.
Ports, pricing (€0.30/kWh default), timeouts, queues are all config-driven.

## Deployment
Docker: `docker compose up --build` · Swarm: `docker-stack.yml` (config with the keys as a swarm secret)
· Native: `deploy/systemd/*.service` with binaries in `/usr/local/bin`.

## Migration (conflict-free)
1. Run gateway alongside existing services on 8100/8101 (no port conflicts).
2. Point new clients (e.g. OpenCode, `examples/opencode-gateway.json`) at `:8100/v1`.
3. Keep direct `:8002` access for existing tools; switch only after verifying
   `/v1/models` identity and streaming through the gateway.
4. Install agents only when ready to use lifecycle control; inference works
   with `direct_url` alone.

## OpenLoop via the gateway

Point OpenLoop's opencode provider at `:8100` instead of the raw backends
(`examples/opencode-openloop.json`, key name `openloop` in config). The gateway
then gives OpenLoop: auto-load of unloaded models, queueing instead of
connection-refused, session affinity (via `x-session-affinity`), and
`DELETE /v1/sessions/{id}` release. Set in OpenLoop's env:

```sh
OPENLOOP_MODEL_URL=http://127.0.0.1:8100/v1
OPENLOOP_LADDER=gateway/glimmer
LLM_GATEWAY_OPENLOOP_KEY=<the openloop key>
```

One logical name is enough: `gateway/glimmer` spans both the 4090 and the
XTX, and the gateway picks the least-active loaded backend (auto-loading one
if none is up) while session affinity keeps a conversation on one GPU. A
second ladder rung only helps if you want a *different* model, not a second
GPU — the gateway already fails over between GPUs for the same model. Pin a
GPU explicitly with `gateway/4090:glimmer` or `gateway/xtx:glimmer` when you
need it. Backends need `"auto_load": true` in the live config (set in
`config.example.json`) or the gateway returns 503 instead of starting one.

To keep the 4090 for OpenLoop alone while it runs (other keys get 503 there):

```sh
llm-gateway reserve 4090 openloop   # llm-gateway release 4090 when done
```

## Switching the XTX model (e.g. to 9B)

The XTX serves one model at a time on :8002. Switching is agent-driven:
`llm start 9b --gpu xtx` → gateway drains active requests on the XTX, stops the
incumbent via the agent's `xtx-stop`, then runs `xtx-model 9b` and verifies
`/v1/models` reports `qwen3.5-9b` before routing. It refuses while requests
are still active after the drain timeout.

Prerequisite: an agent must be running on the XTX host (`:8102`) with the same
`agent_token` as the gateway's `xtx` machine entry:

```sh
# On the XTX host (<xtx-host>), as root:
go build -o /usr/local/bin/llm-agent ./cmd/agent   # or copy the binary
# /etc/llm-gateway/agent.json — see examples/agent-xtx.json, with the real token
systemctl enable --now llm-agent   # deploy/systemd/llm-agent.service
```

Then, from the gateway host:

```sh
go build -o ~/.local/bin/llm-gateway ./cmd/llm
LLM_GATEWAY_MGMT=http://127.0.0.1:8101 LLM_GATEWAY_TOKEN=<admin token> \
  llm-gateway start 9b --gpu xtx
```

## MCP (agents inspecting the gateway)

`cmd/mcp` is a stdio MCP server proxying the management API, so agents
(OpenCode) can call `gateway_status`, `gateway_stats`, `gateway_recent`,
`gateway_start`/`stop`/`restart`, `gateway_gaming`/`work` instead of
shelling out to curl. Build it and register it (see the `llm-gateway`
entry in `~/.config/opencode/opencode.json`):

```sh
go build -o ~/.local/bin/llm-gateway-mcp ./cmd/mcp
# env: LLM_GATEWAY_MGMT (default http://127.0.0.1:8101), LLM_GATEWAY_TOKEN (admin token)
```

## Tests
`go test ./...` — proxy streaming, routing strip, auth, stop-while-active,
reservations, agent allowlist. Disruptive tests use mocks only.

## Limitations
- GPU telemetry degrades to "unavailable" when nvidia-smi/NVML fails (as on this host).
- Agent `/proxy/` is intentionally 501: backend traffic uses `direct_url`; agents do lifecycle only.
- Idle-unload flag is parsed but not acted on; auto-load is implemented.
- Dashboard is a single embedded page (no build step) showing machines/agents with GPU
  telemetry, backends, usage and recent requests — no historical charts yet.
- A key with `models` may use and see only those names; its `policy` field is stored but not used. Key management is create/list only.
- No config hot-reload.
