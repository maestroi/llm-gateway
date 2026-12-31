#!/bin/sh
# Deploy the gateway to Swarm and verify it actually came up healthy.
# Usage: scripts/deploy-swarm.sh [SHA]   (default: HEAD)
# Requires: gh (CI image already published for SHA), ssh to the manager.
set -eu
SHA="${1:-$(git rev-parse HEAD)}"
# CI tags GHCR with the full SHA only; a short SHA has no image and the
# deploy would be rejected/rolled back while the health check still passes
# against the old task. Resolve any short SHA to the full one.
if [ "${#SHA}" -lt 40 ]; then SHA=$(git rev-parse "$SHA"); fi
MANAGER="${MANAGER:-root@192.168.50.151}"
NODE="${NODE:-vm-swarm-worker-02}"
HEALTH_URL="${HEALTH_URL:-https://llm.labstack.cc/health}"

PREV=$(ssh "$MANAGER" "docker service inspect llm-gateway_gateway --format '{{.Spec.TaskTemplate.ContainerSpec.Image}}'")
echo "deploying $SHA (previous: $PREV)"

scp docker-stack.yml "$MANAGER:/tmp/docker-stack.yml"
ssh "$MANAGER" "IMAGE_TAG=$SHA NODE=$NODE docker stack deploy --with-registry-auth -c /tmp/docker-stack.yml llm-gateway"
ssh "$MANAGER" "docker service update --stop-grace-period 60s llm-gateway_gateway"

# HEALTH_URL is only reachable from inside the LAN (Traefik). Fall back to
# the container's own health status on the worker node, so a deploy run
# from outside the LAN doesn't falsely roll back.
WORKER_IP=$(ssh "$MANAGER" "docker node inspect $NODE --format '{{.Status.Addr}}'")
healthy() {
  curl -fsS -m 5 "$HEALTH_URL" >/dev/null 2>&1 && return 0
  ssh -o BatchMode=yes -o ConnectTimeout=5 "root@$WORKER_IP" \
    'docker inspect --format "{{.State.Health.Status}}" $(docker ps -q -f name=llm-gateway_gateway | head -1)' 2>/dev/null | grep -qx healthy
}

for i in $(seq 1 12); do
  if healthy; then
    # Health alone can pass against the previous task if the new image
    # failed to pull (e.g. SHA with no CI build). Require the SHA tag.
    if ssh "$MANAGER" "docker service inspect llm-gateway_gateway --format '{{.Spec.TaskTemplate.ContainerSpec.Image}}'" | grep -q "$SHA"; then
      echo "healthy on $SHA"
      ssh "$MANAGER" "docker service ls --format '{{.Name}} {{.Image}} {{.Replicas}}' | grep llm-gateway"
      exit 0
    fi
    echo "healthy but not on $SHA yet ($i/12)..."
  fi
  echo "waiting for health ($i/12)..."
  sleep 5
done

echo "ERROR: gateway not healthy after deploy; rolling back to $PREV" >&2
ssh "$MANAGER" "docker service update --with-registry-auth --image $PREV llm-gateway_gateway" || true
exit 1
