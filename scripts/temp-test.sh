#!/usr/bin/env bash
# Temporary end-to-end test: builds gateway+mock into a temp dir, runs them on
# ephemeral ports with a temp config/DB, exercises inference, then cleans up.
# Usage: scripts/temp-test.sh [--real] [--docker]
#   --real    also test against the live XTX backend ($XTX_URL, e.g. http://xtx.example.lan:8002).
#             Inference only: no model starts/stops, 4090 never touched.
#   --docker  also test the container image (host network, ephemeral ports).
set -euo pipefail
cd "$(dirname "$0")/.."
REAL=0; DOCKER=0
for a in "$@"; do case "$a" in --real) REAL=1;; --docker) DOCKER=1;; *) echo "unknown arg: $a" >&2; exit 2;; esac; done

TMP=$(mktemp -d /tmp/opencode/llm-gateway-test.XXXXXX)
PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null || true; done
  docker rm -f llm-gateway-temp-test >/dev/null 2>&1 || true
  rm -rf "$TMP"
}
trap cleanup EXIT

go build -o "$TMP/gateway" ./cmd/gateway
go build -o "$TMP/mock" ./cmd/mock

run_case() { # name inference_url mgmt_url model key admin
  local name=$1 url=$2 mgmt=$3 model=$4 key=$5 admin=$6
  echo "== $name ($url) =="
  curl -fsS -H "Authorization: Bearer $key" "$url/v1/models" >/dev/null && echo "  models: ok"
  curl -fsS -m 120 -H "Authorization: Bearer $key" "$url/v1/chat/completions" \
    -d "{\"model\":\"$model\",\"messages\":[{\"role\":\"user\",\"content\":\"Reply with exactly: PONG\"}],\"max_tokens\":8,\"temperature\":0}" \
    | grep -q '"choices"' && echo "  non-streaming: ok"
  curl -fsS -m 120 -N -H "Authorization: Bearer $key" "$url/v1/chat/completions" \
    -d "{\"model\":\"$model\",\"messages\":[{\"role\":\"user\",\"content\":\"Reply with exactly: PONG\"}],\"max_tokens\":8,\"temperature\":0,\"stream\":true}" \
    | grep -q 'data: \[DONE\]' && echo "  streaming: ok"
  [ "$(curl -s -o /dev/null -w '%{http_code}' -H 'Authorization: Bearer wrong' "$url/v1/chat/completions" -d '{"model":"x","messages":[]}')" = 401 ] && echo "  bad key: 401 ok"
  curl -fsS -H "Authorization: Bearer $admin" "$mgmt/admin/stats" >/dev/null && echo "  stats: ok"
}

# --- Mock case: gateway on 18100/18101, mock backend on 18002 ---
python3 - "$TMP" <<'PY'
import json, sys
d = sys.argv[1]
json.dump({"inference_addr": "127.0.0.1:18100", "management_addr": "127.0.0.1:18101",
  "admin_token": "temp-admin", "db_path": d + "/mock.db",
  "machines": [{"id": "mock", "kind": "mock", "direct_url": "http://127.0.0.1:18002"}],
  "backends": [{"id": "glimmer-mock", "machine": "mock", "model": "glimmer15", "port": 18002, "context": 262144, "max_active": 2, "queue_depth": 2}],
  "models": [{"name": "glimmer", "backends": ["glimmer-mock"]}],
  "keys": [{"name": "temp", "key": "temp-key"}]}, open(d + "/mock.json", "w"))
PY
"$TMP/mock" -addr :18002 -model glimmer15 & PIDS+=($!)
"$TMP/gateway" -config "$TMP/mock.json" & PIDS+=($!)
sleep 2
run_case mock http://127.0.0.1:18100 http://127.0.0.1:18101 glimmer temp-key temp-admin
kill "${PIDS[@]}" 2>/dev/null || true; wait 2>/dev/null || true; PIDS=()

# --- Real XTX case (inference only) ---
if [ "$REAL" = 1 ]; then
  python3 - "$TMP" <<'PY'
import json, os, sys
d = sys.argv[1]
json.dump({"inference_addr": "127.0.0.1:18100", "management_addr": "127.0.0.1:18101",
  "admin_token": "temp-admin", "db_path": d + "/real.db",
  "machines": [{"id": "xtx", "kind": "amd", "direct_url": os.environ["XTX_URL"], "gpu_watts": 355}],
  "backends": [{"id": "glimmer-xtx", "machine": "xtx", "model": "glimmer15", "port": 8002, "context": 262144, "max_active": 1, "queue_depth": 2}],
  "models": [{"name": "glimmer", "backends": ["glimmer-xtx"]}],
  "keys": [{"name": "temp", "key": "temp-key"}]}, open(d + "/real.json", "w"))
PY
  "$TMP/gateway" -config "$TMP/real.json" & PIDS+=($!)
  sleep 2
  run_case "real XTX" http://127.0.0.1:18100 http://127.0.0.1:18101 glimmer temp-key temp-admin
  kill "${PIDS[@]}" 2>/dev/null || true; wait 2>/dev/null || true; PIDS=()
fi

# --- Container case (host network, XTX config) ---
if [ "$DOCKER" = 1 ]; then
  [ "$REAL" = 1 ] || { echo "--docker needs --real (container config points at XTX)"; exit 2; }
  docker compose build -q
  # Container runs as non-root and cannot write into the 0700 temp dir:
  # give it a fresh DB file directly under /tmp.
  sed "s|$TMP/real.db|/tmp/llm-gateway-temp-$$.db|" "$TMP/real.json" > "$TMP/real-docker.json"
  rm -f "/tmp/llm-gateway-temp-$$.db"
  docker run -d --name llm-gateway-temp-test --network host \
    -v "$TMP/real-docker.json:/etc/llm-gateway/config.json:ro" llm-gateway-gateway >/dev/null
  sleep 2
  run_case "container (XTX)" http://127.0.0.1:18100 http://127.0.0.1:18101 glimmer temp-key temp-admin
fi

echo "TEMP TEST PASSED"
