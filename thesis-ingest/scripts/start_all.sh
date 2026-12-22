#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
RUNTIME="$ROOT/.runtime"
API_PID="$RUNTIME/dashboard-api.pid"
WEB_PID="$RUNTIME/dashboard-web.pid"
API_LOG="$RUNTIME/dashboard-api.log"
WEB_LOG="$RUNTIME/dashboard-web.log"
AIRFLOW_COMPOSE=(docker compose -f docker-compose.airflow.yml)
OHIF_COMPOSE=(docker compose -f docker-compose.ohif.yml)

usage() { echo "Usage: $0 [start|stop|status]"; }
port_ready() { curl --silent --fail --max-time 2 "$1" >/dev/null 2>&1; }
http_status() { curl --silent --output /dev/null --write-out '%{http_code}' --max-time 2 "$1" 2>/dev/null || true; }
port_pids() {
  ss -H -ltnp 'sport = :5173' 2>/dev/null | sed -n 's/.*pid=\([0-9][0-9]*\).*/\1/p' | sort -u
}
stop_pidfile() {
  local file="$1" name="$2" pid
  if [[ -f "$file" ]]; then
    pid="$(cat "$file")"
    if [[ "$pid" =~ ^[0-9]+$ ]] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
      echo "Stopped $name (PID $pid)."
    fi
    rm -f "$file"
  fi
}
wait_for() {
  local url="$1" name="$2" limit="${3:-40}" i
  for ((i=0; i<limit; i++)); do
    port_ready "$url" && { echo "$name ready at $url"; return 0; }
    sleep 1
  done
  echo "$name did not become ready at $url." >&2
  if [[ "$name" == "Dashboard" && -f "$WEB_PID" ]]; then
    local pid
    pid="$(cat "$WEB_PID")"
    if kill -0 "$pid" 2>/dev/null; then
      echo "Vite process $pid is still running; check the bind address or port." >&2
    else
      echo "Vite process $pid exited before responding." >&2
    fi
    tail -n 40 "$WEB_LOG" >&2 || true
  else
    echo "Check logs under $RUNTIME." >&2
  fi
  return 1
}

action="${1:-start}"
case "$action" in
  start)
    for bin in docker uv curl; do
      command -v "$bin" >/dev/null || { echo "Missing required command: $bin" >&2; exit 1; }
    done
    [[ -f .env ]] || { echo "Create .env first (see .env.example)." >&2; exit 1; }
    grep -Eq '^CATALOG_DB_PASSWORD=.+$' .env || { echo "Set CATALOG_DB_PASSWORD in .env before starting." >&2; exit 1; }
    [[ -x frontend/node_modules/.bin/vite ]] || {
      echo "Frontend packages are missing. Run: cd frontend && npm install" >&2
      exit 1
    }
    mkdir -p "$RUNTIME"
    bash scripts/prepare_layers.sh
    echo "Starting local catalog and Airflow services..."
    "${AIRFLOW_COMPOSE[@]}" up -d --build
    echo "Starting OHIF viewer..."
    "${OHIF_COMPOSE[@]}" up -d

    if ! port_ready http://127.0.0.1:8000/api/health; then
      nohup uv run --no-sync multimodal-pipeline-api >"$API_LOG" 2>&1 </dev/null &
      echo "$!" > "$API_PID"
    else
      echo "Dashboard API already running."
    fi
    dashboard_status="$(http_status http://127.0.0.1:5173/)"
    if [[ "$dashboard_status" =~ ^2[0-9][0-9]$ ]]; then
      echo "Dashboard already responding on port 5173 (HTTP $dashboard_status)."
    else
      for pid in $(port_pids); do
        command_line="$(ps -p "$pid" -o args= 2>/dev/null || true)"
        if [[ "$command_line" == *"$ROOT/frontend/node_modules"* ]]; then
          echo "Stopping stale project Vite process $pid before restart."
          kill "$pid" 2>/dev/null || true
        else
          echo "Port 5173 is occupied by another process${command_line:+: $command_line}." >&2
          echo "Stop that process or use its existing dashboard, then rerun this script." >&2
          exit 1
        fi
      done
      for _ in {1..10}; do
        [[ -z "$(port_pids)" ]] && break
        sleep 1
      done
      if [[ -n "$(port_pids)" ]]; then
        echo "Port 5173 is still occupied after stopping the stale Vite process." >&2
        exit 1
      fi
      nohup setsid bash -c 'cd "$1" && exec ./node_modules/.bin/vite --host 0.0.0.0 --strictPort' _ "$ROOT/frontend" >"$WEB_LOG" 2>&1 </dev/null &
      echo "$!" > "$WEB_PID"
    fi

    wait_for http://127.0.0.1:8000/api/health "Dashboard API"
    wait_for http://127.0.0.1:5173/ "Dashboard"
    wait_for http://127.0.0.1:8080/ "Airflow" 120
    wait_for http://127.0.0.1:3000/ "OHIF viewer"
    echo
    echo "Everything is up:"
    echo "  Dashboard:   http://localhost:5173"
    echo "  Airflow:     http://localhost:8080"
    echo "  OHIF:        http://localhost:3000"
    echo "  API health:  http://localhost:8000/api/health"
    echo "Logs: $RUNTIME"
    echo "Stop with: $0 stop"
    ;;
  stop)
    stop_pidfile "$WEB_PID" "Dashboard frontend"
    stop_pidfile "$API_PID" "Dashboard API"
    "${OHIF_COMPOSE[@]}" down
    "${AIRFLOW_COMPOSE[@]}" down
    ;;
  status)
    "${AIRFLOW_COMPOSE[@]}" ps
    "${OHIF_COMPOSE[@]}" ps
    for entry in "Dashboard API|http://127.0.0.1:8000/api/health" "Dashboard|http://127.0.0.1:5173/" "Airflow|http://127.0.0.1:8080/" "OHIF|http://127.0.0.1:3000/"; do
      name="${entry%%|*}"; url="${entry#*|}"
      if port_ready "$url"; then echo "$name: up"; else echo "$name: down"; fi
    done
    ;;
  *) usage; exit 2 ;;
esac
