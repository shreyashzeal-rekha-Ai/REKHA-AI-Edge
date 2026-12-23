#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

MODE="docker"
BUILD="true"
for arg in "$@"; do
  case "$arg" in
    --local) MODE="local" ;;
    --docker) MODE="docker" ;;
    --no-build) BUILD="false" ;;
    --build) BUILD="true" ;;
    -h|--help)
      echo "Usage: ./restart.sh [--docker|--local] [--build|--no-build]"
      exit 0
      ;;
    *)
      echo "Unknown option: $arg" >&2
      exit 1
      ;;
  esac
done

mkdir -p "$SCRIPT_DIR/data"

stop_local() {
  local pids
  pids="$(pgrep -f "edge\.main" || true)"
  if [[ -n "$pids" ]]; then
    echo "Stopping local edge.main process(es): $pids"
    kill -TERM $pids 2>/dev/null || true
    for _ in $(seq 1 20); do
      if ! pgrep -f "edge\.main" >/dev/null 2>&1; then
        break
      fi
      sleep 0.5
    done
    pids="$(pgrep -f "edge\.main" || true)"
    if [[ -n "$pids" ]]; then
      kill -KILL $pids 2>/dev/null || true
    fi
  fi
}

wait_health() {
  local port="${HEALTH_PORT:-9108}"
  if [[ -f .env ]]; then
    local env_port
    env_port="$(grep -E '^HEALTH_PORT=' .env | tail -n1 | cut -d= -f2- | tr -d '[:space:]' || true)"
    [[ -n "$env_port" ]] && port="$env_port"
  fi
  if [[ "$port" == "0" ]]; then
    echo "Health endpoint disabled (HEALTH_PORT=0)."
    return 0
  fi
  echo "Waiting for RekhAIEdge at http://127.0.0.1:${port}/healthz ..."
  for _ in $(seq 1 30); do
    if curl -sf "http://127.0.0.1:${port}/healthz" >/dev/null 2>&1; then
      echo "RekhAIEdge is healthy:"
      curl -sS "http://127.0.0.1:${port}/healthz"
      echo ""
      return 0
    fi
    sleep 1
  done
  echo "WARNING: health check timed out on port ${port}" >&2
  return 1
}

if [[ "$MODE" == "docker" ]]; then
  stop_local
  export HOST_UID="$(id -u)"
  export HOST_GID="$(id -g)"
  if [[ "$BUILD" == "true" ]]; then
    echo "Rebuilding and starting rekha-edge container..."
    docker compose up -d --build --force-recreate --remove-orphans
  else
    echo "Restarting rekha-edge container (no rebuild)..."
    docker compose up -d --force-recreate --remove-orphans
  fi
  docker compose ps
  wait_health
else
  if command -v docker >/dev/null 2>&1 && docker ps -a --format '{{.Names}}' | grep -qx 'rekha-edge'; then
    echo "Stopping Docker container rekha-edge..."
    docker compose down || true
  fi
  stop_local
  echo "Starting local .venv edge.main..."
  nohup "$SCRIPT_DIR/.venv/bin/python" -m edge.main --env-file "$SCRIPT_DIR/.env" \
    >"$SCRIPT_DIR/data/edge.log" 2>&1 &
  echo "Started PID $! (log: $SCRIPT_DIR/data/edge.log)"
  wait_health
fi
