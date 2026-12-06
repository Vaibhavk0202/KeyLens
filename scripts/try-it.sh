#!/usr/bin/env bash
# Builds the toy server, starts it, runs a few commands through redis-cli, then stops it.
# Needs redis-cli on the PATH.
set -euo pipefail
cd "$(dirname "$0")/.."

PORT="${PORT:-6380}"
./gradlew -q jar
java -jar build/libs/keylens.jar --port "$PORT" &
server=$!
trap 'kill "$server" 2>/dev/null' EXIT

for _ in $(seq 50); do
  redis-cli -p "$PORT" PING >/dev/null 2>&1 && break
  sleep 0.1
done

run() {
  echo "> $*"
  redis-cli -p "$PORT" "$@"
}

run PING
run SET greeting "hello world"
run GET greeting
run INCR visits
run INCR visits
run SET session:42 alice PX 500
run GET session:42
run TTL session:42
run PTTL session:42
run TTL greeting
run MGET greeting session:42 missing
sleep 0.6
echo "(600 ms later)"
run GET session:42
run SET temp:1 a PX 200
run SET temp:2 b PX 200
run DBSIZE
sleep 0.5
echo "(500 ms later; no command has touched temp:1 or temp:2, so active expiry deleted them)"
run DBSIZE
run FLY to the moon
