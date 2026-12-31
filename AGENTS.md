# Agent notes — llm-gateway

## Deployment: Swarm only, full SHA only

- **The gateway runs ONLY as a Docker Swarm service** (`llm-gateway_gateway`,
  on `vm-swarm-worker-02`, via manager `root@192.168.50.151`), exposed by
  Traefik at `https://llm.labstack.cc` (8100) and
  `https://llm-admin.labstack.cc` (8101). Do NOT install, enable, or start a
  local `llm-gateway.service` on this machine — a second local gateway races
  the Swarm one (duplicate probing, idle-fallback/preempt, separate DB).
- This machine (192.168.50.81, the 4090) keeps only `llm-agent` (:8102) and
  the model units (e.g. `glimmer-solo` :8002) — the Swarm gateway talks to
  them via the agent. Those are not the gateway.
- **Always use the full 40-char SHA.** CI tags GHCR images only as
  `ghcr.io/maestroi/llm-gateway:<full-sha>` (plus `latest`). A short SHA
  (e.g. `38eda58`) has no image: tasks get rejected, the stack rolls back,
  and the deploy script's health check can still pass against the old task.
  Deploy with `scripts/deploy-swarm.sh $(git rev-parse HEAD)` — the script
  resolves short SHAs, but pass the full one anyway.
- Flow: commit → push `main` → wait for CI (`gh run watch`) → verify the
  full-SHA image exists (`docker manifest inspect`) → `scripts/deploy-swarm.sh`.
  Verify afterwards: service is `1/1` on the full SHA and
  `https://llm.labstack.cc/health` returns ok.
