#!/usr/bin/env bash
# Reproducible live profile: fixed loopback ports, background load, a 30s CPU
# profile, then shutdown. A manual teaching step — not part of `make test`.
set -euo pipefail

API_ADDR=127.0.0.1:8080
DEBUG_ADDR=127.0.0.1:6060

data=$(mktemp -d)
bin=$(mktemp -u)
serve_pid=""
load_pid=""
cleanup() {
    [ -n "$load_pid" ] && kill "$load_pid" 2>/dev/null || true
    [ -n "$serve_pid" ] && kill "$serve_pid" 2>/dev/null || true
    rm -rf "$data" "$bin"
}
trap cleanup EXIT

go build -o "$bin" ./cmd/forge
"$bin" serve -addr "$API_ADDR" -data "$data" -workers 4 \
    -debug-addr "$DEBUG_ADDR" >/dev/null &
serve_pid=$!

# Readiness without a sleep: retry until the debug listener answers.
curl -sf --retry 10 --retry-delay 1 --retry-connrefused \
    "http://$DEBUG_ADDR/debug/vars" >/dev/null

# Bounded background load for the duration of the capture. The pause is load
# shaping, not synchronization: without it curl saturates the loopback.
(
    for _ in $(seq 1 5000); do
        curl -sf -X POST "http://$API_ADDR/jobs" \
            -d '{"command":["true"]}' >/dev/null || true
        sleep 0.01
    done
) &
load_pid=$!

curl -sf "http://$DEBUG_ADDR/debug/vars"
mkdir -p profiles
curl -sf -o profiles/live.cpu \
    "http://$DEBUG_ADDR/debug/pprof/profile?seconds=30"
echo "profile written: go tool pprof -top profiles/live.cpu"
