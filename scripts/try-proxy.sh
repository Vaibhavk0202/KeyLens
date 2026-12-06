#!/usr/bin/env bash
# Starts Redis (or phase 1's toy server if redis-server isn't installed), puts the proxy in front of
# it, sends a few commands through the proxy, then stops both. The proxy prints its latency table.
set -euo pipefail
cd "$(dirname "$0")/.."

UPSTREAM_PORT="${UPSTREAM_PORT:-6382}"
PROXY_PORT="${PROXY_PORT:-6392}"
JAR=build/libs/keylens.jar

./gradlew -q jar
if command -v redis-server >/dev/null; then
  echo "Upstream: real Redis on port $UPSTREAM_PORT"
  redis-server --port "$UPSTREAM_PORT" --save "" --appendonly no >/dev/null &
else
  echo "Upstream: phase 1's toy server on port $UPSTREAM_PORT (redis-server isn't installed)"
  java -jar "$JAR" --port "$UPSTREAM_PORT" >/dev/null &
fi
upstream=$!
java -jar "$JAR" proxy --port "$PROXY_PORT" --upstream "127.0.0.1:$UPSTREAM_PORT" &
proxy=$!
trap 'kill "$proxy" "$upstream" 2>/dev/null' EXIT

if command -v redis-cli >/dev/null; then
  cli() { redis-cli --no-raw -p "$PROXY_PORT" "$@"; } # --no-raw: show (nil), (integer) and (error) as in a terminal
else
  cli() { java -jar "$JAR" cli -p "$PROXY_PORT" "$@"; }
fi
sleep 1
for _ in $(seq 50); do
  cli PING >/dev/null 2>&1 && break
  sleep 0.2
done

run() { # prints the command, quoting arguments that contain spaces, then sends it
  local shown=">" arg
  for arg in "$@"; do
    case "$arg" in
      *" "*) shown+=" \"$arg\"" ;;
      *) shown+=" $arg" ;;
    esac
  done
  echo "$shown"
  cli "$@"
}

echo
run SET greeting "hello world"
run GET greeting
run INCR visits
run INCR visits
run GET missing
run FLY to the moon

kill -TERM "$proxy" # like Ctrl+C: the proxy prints its summary, then exits
wait "$proxy" || true
