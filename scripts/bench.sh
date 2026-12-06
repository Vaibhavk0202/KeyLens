#!/usr/bin/env bash
# Benchmarks the toy server against real Redis on the same machine with redis-benchmark.
# Needs redis-server and redis-benchmark on the PATH. Numbers vary a lot between machines,
# so only compare runs made on the same one.
set -euo pipefail
cd "$(dirname "$0")/.."

TOY_PORT=6380
REDIS_PORT=6381
REQUESTS="${REQUESTS:-500000}"

./gradlew -q jar
java -jar build/libs/keylens.jar --port "$TOY_PORT" >/dev/null &
toy=$!
redis-server --port "$REDIS_PORT" --save "" --appendonly no >/dev/null &
real=$!
trap 'kill "$toy" "$real" 2>/dev/null' EXIT

for port in "$TOY_PORT" "$REDIS_PORT"; do
  for _ in $(seq 50); do
    redis-cli -p "$port" PING >/dev/null 2>&1 && break
    sleep 0.1
  done
done

bench() {
  redis-benchmark -p "$1" -t set,get -n "$REQUESTS" -c 50 -P "$2" -q | tr "\r" "\n" | grep "requests per second"
}

echo "Warming up the JVM..."
bench "$TOY_PORT" 1 >/dev/null
bench "$TOY_PORT" 16 >/dev/null

for pipeline in 1 16; do
  echo
  echo "== 50 clients, pipeline $pipeline: toy server"
  bench "$TOY_PORT" "$pipeline"
  echo "== 50 clients, pipeline $pipeline: real Redis $(redis-server --version | grep -o 'v=[0-9.]*')"
  bench "$REDIS_PORT" "$pipeline"
done
