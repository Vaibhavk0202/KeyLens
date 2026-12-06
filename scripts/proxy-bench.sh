#!/usr/bin/env bash
# Measures what the proxy costs: latency and throughput straight to Redis, through the proxy with
# its analytics off (forwarding and timing only), and through the proxy as it normally runs, with
# every request counted per key pattern. The last two differ only by the analytics.
# Needs redis-server, redis-cli and redis-benchmark on the PATH. With 4 or more cores and taskset,
# Redis, the proxy and the load generator each get their own cores so they don't compete.
# Prints medians of RUNS runs (default 5). Only compare numbers measured on the same machine.
set -euo pipefail
cd "$(dirname "$0")/.."

REDIS_PORT=6381
PROXY_PORT=6391       # analytics on
PLAIN_PORT=6393       # analytics off
API_PORT="${API_PORT:-9391}"
RUNS="${RUNS:-5}"
REQUESTS="${REQUESTS:-100000}"
JAR=build/libs/keylens.jar
OUT=$(mktemp -d)

# "$(on_cores 0) command" runs command on core 0 when possible. taskset execs the command, so $!
# is still the command's own process id.
on_cores() {
  if command -v taskset >/dev/null && [ "$(nproc)" -ge 4 ]; then echo "taskset -c $1"; fi
}

./gradlew -q jar
$(on_cores 0) redis-server --port "$REDIS_PORT" --save "" --appendonly no >/dev/null &
redis_pid=$!
# Both proxies get cores 1 and 2: only one is busy at a time, and the idle one sleeps.
$(on_cores 1,2) java -jar "$JAR" proxy --port "$PROXY_PORT" --upstream "127.0.0.1:$REDIS_PORT" \
  --api "127.0.0.1:$API_PORT" >"$OUT/proxy.log" &
proxy_pid=$!
$(on_cores 1,2) java -jar "$JAR" proxy --port "$PLAIN_PORT" --upstream "127.0.0.1:$REDIS_PORT" \
  --analytics off >"$OUT/plain.log" &
plain_pid=$!
trap 'kill "$proxy_pid" "$plain_pid" "$redis_pid" 2>/dev/null; rm -rf "$OUT"' EXIT
for port in "$REDIS_PORT" "$PROXY_PORT" "$PLAIN_PORT"; do
  for _ in $(seq 100); do
    redis-cli -p "$port" PING >/dev/null 2>&1 && break
    sleep 0.1
  done
done

echo "Warming up the proxies' JIT compilers..."
for port in "$PROXY_PORT" "$PLAIN_PORT"; do
  $(on_cores 3) redis-benchmark -p "$port" -t set,get -n 300000 -c 50 -q >/dev/null
  $(on_cores 3) redis-benchmark -p "$port" -t set,get -n 300000 -c 50 -P 16 -q >/dev/null
  $(on_cores 3) java -jar "$JAR" bench -p "$port" --requests 50000 >/dev/null
done

median() { sort -g | awk '{v[NR] = $1} END {print v[int((NR + 1) / 2)]}'; }

for run in $(seq "$RUNS"); do
  echo "Run $run of $RUNS..."
  for target in direct plain proxy; do
    case "$target" in
      direct) port=$REDIS_PORT ;;
      plain) port=$PLAIN_PORT ;;
      proxy) port=$PROXY_PORT ;;
    esac
    # One client: microsecond latency from the bench tool. Fields: name p50 x us p90 x us p99 x us ...
    $(on_cores 3) java -jar "$JAR" bench -p "$port" --requests "$REQUESTS" | awk -v t="$target" -v d="$OUT" '
      $1 == "SET" || $1 == "GET" {
        print $3 >> (d "/" t "-" $1 "-p50"); print $9 >> (d "/" t "-" $1 "-p99"); print $12 >> (d "/" t "-" $1 "-p999")
      }'
    # 50 clients, without and with pipelining: CSV columns are test, rps, avg, min, p50, p95, p99, max.
    for pipeline in 1 16; do
      $(on_cores 3) redis-benchmark -p "$port" -t set,get -n $((REQUESTS * 5)) -c 50 -P "$pipeline" --csv 2>/dev/null |
        tr -d '"' | awk -F, -v t="$target" -v p="$pipeline" -v d="$OUT" '
          $1 == "SET" || $1 == "GET" {
            print $2 >> (d "/" t "-" $1 "-rps-P" p); print $5 * 1000 >> (d "/" t "-" $1 "-p50-P" p); print $7 * 1000 >> (d "/" t "-" $1 "-p99-P" p)
          }'
    done
  done
done

row() { # row LABEL METRIC UNIT
  local direct plain proxy
  direct=$(median <"$OUT/direct-$2")
  plain=$(median <"$OUT/plain-$2")
  proxy=$(median <"$OUT/proxy-$2")
  if [ "$3" = us ]; then
    awk -v l="$1" -v a="$direct" -v b="$plain" -v c="$proxy" \
      'BEGIN {printf "| %s | %.0f µs | %.0f µs | %.0f µs | %+.0f µs | %+.0f µs |\n", l, a, b, c, c - a, c - b}'
  else
    awk -v l="$1" -v a="$direct" -v b="$plain" -v c="$proxy" '
      function commas(n,   s, r) {
        s = sprintf("%.0f", n)
        while (length(s) > 3) { r = "," substr(s, length(s) - 2) r; s = substr(s, 1, length(s) - 3) }
        return s r
      }
      BEGIN {printf "| %s | %s/s | %s/s | %s/s | %+.0f%% | %+.0f%% |\n", l, commas(a), commas(b), commas(c), (c - a) * 100 / a, (c - b) * 100 / b}'
  fi
}

echo
echo "Median of $RUNS runs on $(nproc) cores. Redis $(redis-server --version | grep -o 'v=[0-9.]*' | cut -c3-)."
echo
echo "| Test | Direct to Redis | Proxy, analytics off | Proxy, analytics on | Proxy's cost | Analytics' part |"
echo "| --- | --- | --- | --- | --- | --- |"
row "GET latency p50, 1 client" GET-p50 us
row "GET latency p99, 1 client" GET-p99 us
row "GET latency p99.9, 1 client" GET-p999 us
row "SET latency p50, 1 client" SET-p50 us
row "SET latency p99, 1 client" SET-p99 us
row "GET latency p50, 50 clients" GET-p50-P1 us
row "GET latency p99, 50 clients" GET-p99-P1 us
row "GET throughput, 50 clients" GET-rps-P1 rps
row "SET throughput, 50 clients" SET-rps-P1 rps
row "GET throughput, 50 clients, pipeline 16" GET-rps-P16 rps
row "SET throughput, 50 clients, pipeline 16" SET-rps-P16 rps

echo
if command -v curl >/dev/null && overview=$(curl -s --noproxy '*' "http://127.0.0.1:$API_PORT/api/overview"); then
  counted=$(echo "$overview" | grep -o '"counted":[0-9]*' | cut -d: -f2)
  dropped=$(echo "$overview" | grep -o '"dropped":[0-9]*' | cut -d: -f2)
  awk -v c="$counted" -v d="$dropped" '
    function commas(n,   s, r) {
      s = sprintf("%.0f", n)
      while (length(s) > 3) { r = "," substr(s, length(s) - 2) r; s = substr(s, 1, length(s) - 3) }
      return s r
    }
    BEGIN {printf "The analytics thread counted %s requests, and missed %s because it fell behind.\n", commas(c), commas(d)}'
fi
