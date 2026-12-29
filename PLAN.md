# LLM Gateway — Implementation Plan

## Discovered infrastructure (read-only inspection, 2026-12-29)
- Local RTX 4090: user systemd units on :8002 (except players :8003):
  `glimmer-solo` (llama.cpp, glimmer15, 256K), `muse-solo` (muse-inference, glimmer15),
  `qwen4-solo` (seppia, qwen4-35b-a3b, 256K), `caveling-solo`/`caveling-long`
  (local-llm-server), `swift15-solo`, `qwen38-solo`, `openemergence-players`
  (llama.cpp qwen3.5-9b, :8003, 48 slots). Existing `llm` CLI starts units and
  polls `/health` + `/v1/models` for the expected id/alias. `steam-llm` stops a
  profile list, runs a game, restarts what was running.
- XTX <xtx-host>: `/usr/local/bin/xtx-model {players|9b|qwen35|qwen4|glimmer|status}`
  via `ssh root@...`; backend :8002. Currently serving `glimmer15`.
- OpenCode: local provider `qwen3.8-27b` → 127.0.0.1:8002/v1; `avalon` → <xtx-host>:8002/v1.
- nvidia-smi present but NVML driver/library mismatch on this host → GPU telemetry
  must degrade to "unavailable", never fail routing.
- Go 1.27 available. No existing gateway code; repo is empty git dir.

## Design (stdlib-only Go + modernc.org/sqlite, no other deps)
- `cmd/gateway` — inference :8100, management :8101 (dashboard + admin API + /metrics).
- `cmd/agent` — :8102 on each GPU host; allowlisted systemd actions only
  (start/stop/restart/status for configured units, or `xtx-model` subcommands via
  local exec), heartbeat, GPU probe (nvidia-smi / rocm-smi, best-effort).
- `cmd/llm` — new CLI talking to management API; does not touch existing `llm`.
- `cmd/mock` — mock OpenAI backend + mock agent mode for tests.
- Config: single YAML-ish JSON file (encoding/json, no YAML dep) describing
  machines, backends (unit, port, model ids, context), logical models, keys,
  policies, pricing. Hot-reload via SIGHUP / POST /admin/reload.
- Routing: logical name → candidate backends; prefer loaded+healthy+identity-verified,
  then fewest active, queue depth, context fit, GPU preference, session affinity
  (header `X-Session-Id` / routing JSON). Never substitute a different model id.
  Bounded per-backend queue (semaphore + wait), timeouts, no retry after first
  streamed byte. Model switch blocked while active requests on that backend.
  Single-flight start per backend.
- Lifecycle: agent-driven start/stop/restart, readiness = /health + /v1/models
  identity check. Idle unload + auto-load optional. Gaming mode: drain 4090,
  remember prior model, work mode restores. Reservations + maintenance block
  routing/starts. Manual stops respected (no auto-restart of manually stopped).
- Auth: inference keys (SHA-256 hashed, per-app, default policy), admin token,
  per-agent token. Size limits, configurable binds.
- Stats: SQLite (requests, hourly aggregates, routing decisions, GPU samples).
  No prompts/responses stored. Prometheus /metrics on management port.
- Dashboard: embedded single-page HTML/JS (no build step) polling management API.

## Phases
1. Core: config, store, auth, proxy (streaming, cancellation, field preservation,
   routing JSON strip), /v1/models, metrics. Mock backend. Tests.
2. Lifecycle: agent protocol, start/stop/switch, readiness, gaming/work,
   reservations, maintenance, idle unload. Tests with mock agent.
3. CLI + dashboard + keys management. Integration test end-to-end.
4. Packaging: Dockerfile, compose, swarm stack, systemd units, docs, example
   config matching discovered infra, OpenCode example, migration notes.

## Safety
No deployment, no service changes, no overwrite of existing `llm` during dev.
Disruptive tests only against mocks on ephemeral ports.
