# Progress

- [x] Phase 0: read-only inspection (PLAN.md)
- [x] Phase 1: core gateway, SQLite, auth, proxy/streaming, routing, metrics, mock
- [x] Phase 2: lifecycle (agent allowlist, start/stop/restart, gaming/work, reservations, maintenance)
- [x] Phase 3: CLI + embedded dashboard + key management (create/list only)
- [x] Phase 4: Dockerfile, compose, swarm stack, systemd units, docs, example config, OpenCode example
- [x] Review fixes (2026-12-29): XTX `xtx-stop` + verified shutdown; machine-level locks;
      gaming drain/exclusion/restore with error propagation; hard GPU pins; logical→backend
      model translation; queue-depth enforcement + post-acquire revalidation; machine-op
      error propagation; race-safe state (State returns copies, agent mock mutex);
      regression tests for all of the above. `go test -race ./...` and `go vet ./...` pass.
- [x] Final: end-to-end smoke vs mock verified (non-streaming, SSE, stats tokens, metrics, CLI)
- [x] CI: `.github/workflows/ci.yml` (vet, `go test -race`, build, Docker build + GHCR push on main)
- [x] Real test vs live XTX (<xtx-host>:8002, glimmer15): binary and container both served
      non-streaming + streaming chat through the gateway; 4090 untouched (openloop), marked
      `maintenance: true` in config.example.json

## Incomplete / not yet implemented (audited against original requirements)
- Idle unloading: `idle_unload_seconds` is parsed but never acted on.
- Agent liveness: gateway polls authenticated agent `/gpu` on the probe cycle, tracks
  last-seen/online (45s stale = offline), exposes it in `/admin/status` + `llm_agent_online`
  metric, and persists GPU samples to `gpu_samples`. No alerting on offline agents.
- Dashboard: machines/agents with GPU telemetry, backends, usage table (per app/model),
  recent-requests table, keys. No historical charts yet.
- Per-application default policies: `policy`/`models` fields exist on keys but are not
  enforced on inference requests.
- API key management: create/list only; no delete/rotate.
- Agent `/proxy/` returns 501 by design (backend traffic uses `direct_url`).
- GPU telemetry degrades to "unavailable" when nvidia-smi/NVML fails (as on this host).
- No hot-reload of config (SIGHUP / reload endpoint not implemented).
- XTX lifecycle (switching models from the gateway) needs the agent on the XTX host; until then the gateway only routes.
