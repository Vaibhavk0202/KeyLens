#!/usr/bin/env bash
# Starts Redis (or phase 1's toy server if redis-server isn't installed), puts the proxy in front of
# it, sends a few commands and then a scripted workload through the proxy, reads the proxy's stats
# API, then stops both. The proxy prints its tables, which match the workload's own count.
set -euo pipefail
cd "$(dirname "$0")/.."

UPSTREAM_PORT="${UPSTREAM_PORT:-6382}"
PROXY_PORT="${PROXY_PORT:-6392}"
API_PORT="${API_PORT:-9392}"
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
java -jar "$JAR" proxy --port "$PROXY_PORT" --upstream "127.0.0.1:$UPSTREAM_PORT" --api "127.0.0.1:$API_PORT" &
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

echo
echo "> java -jar $JAR workload -p $PROXY_PORT --requests 5000"
java -jar "$JAR" workload -p "$PROXY_PORT" --requests 5000

if command -v curl >/dev/null; then
  echo
  echo "> curl -s http://127.0.0.1:$API_PORT/api/overview"
  curl -s --noproxy '*' "http://127.0.0.1:$API_PORT/api/overview"
  echo
fi

echo
kill -TERM "$proxy" # like Ctrl+C: the proxy prints its tables, then exits
wait "$proxy" || true
