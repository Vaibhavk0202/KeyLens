# KeyLens

KeyLens is a proxy that sits between an app and Redis. It will explain cache problems that
Redis can't report itself, such as a key prefix that uses a lot of memory but rarely gets hits.
It is built in phases, and each one ends with a check you can run.

| Phase | What it adds | Status |
| --- | --- | --- |
| 1 | A tiny Redis-compatible server, to learn RESP and the event loop | Done |
| 2 | The pass-through proxy: forwards every byte unchanged and times every request | Done |
| 3 | Per-prefix hit rates and latency, counted off the hot path | Next |

## Build it

You need Java 21 or newer. Gradle downloads itself through the wrapper.

```bash
./gradlew test    # 85 tests; the 8 real-Redis ones are skipped where redis-server isn't installed
./gradlew jar
```

The jar does four things:

| Command | What it does |
| --- | --- |
| `java -jar build/libs/keylens.jar proxy` | The proxy: listens on 6390 and forwards to Redis on 6379 |
| `java -jar build/libs/keylens.jar` | Phase 1's toy server, on 6380 |
| `java -jar build/libs/keylens.jar cli` | A small redis-cli for machines without one, such as Windows |
| `java -jar build/libs/keylens.jar bench` | Measures latency to the microsecond, which redis-benchmark can't |

## Phase 2: the proxy

### Try it

Start Redis on its usual port, 6379, then the proxy:

```text
java -jar build/libs/keylens.jar proxy
KeyLens proxy listening on 127.0.0.1:6390, forwarding to Redis at 127.0.0.1:6379 (Ctrl+C to stop)
Redis at 127.0.0.1:6379 is reachable.
```

Point an app or a client at port 6390 instead of 6379. Nothing else changes:

```text
redis-cli -p 6390                 (or: java -jar build/libs/keylens.jar cli -p 6390)
127.0.0.1:6390> SET greeting "hello world"
OK
127.0.0.1:6390> GET greeting
"hello world"
```

While traffic flows, the proxy prints a line every 10 seconds. Press Ctrl+C to stop it and see
each command's round trip to Redis:

```text
Redis round trip per command, from the end of each request to the end of its reply:
  command               replies    p50 ms    p99 ms    max ms   errors
  GET                   300,002     0.520     1.450     3.293        0
  SET                   300,001     0.618     1.483     4.686        0
  HGETALL                     1     0.121     0.121     0.121        0
  FOO                         1     0.194     0.194     0.194        1
```

Options: `--port 6390`, `--bind 127.0.0.1` and `--upstream host:port`. With no Redis at hand,
`--upstream 127.0.0.1:6380` puts the proxy in front of phase 1's toy server instead.
`./scripts/try-proxy.sh` does all of this in one go.

### How it works

1. **One Redis connection per app connection.** Transactions, pub/sub, blocking commands and
   `SELECT` then work unchanged, because each app keeps its own Redis session.
2. **One thread, two sockets per client.** The event loop is phase 1's, with a Java NIO
   `Selector` watching both the app's socket and its Redis socket.
3. **No copies, bounded memory.** Each direction has one 16 KB direct buffer. Bytes are read into
   it and written to the other socket from the same buffer. When a buffer fills up, the proxy stops
   reading that side and TCP pushes back on the sender, so each connection's buffers stay at 32 KB
   whatever the traffic.
4. **Frame, don't parse.** `RequestFramer` and `ReplyFramer` watch the bytes go by and only find
   where each request and reply ends. They keep the command name and the first two arguments, so a
   100 MB value streams through as a countdown of its length. Nesting needs no stack, just a count
   of the values still needed to finish the reply.
5. **Timing by FIFO.** Each complete request goes into a queue with its arrival time. Redis
   answers a connection's requests in order, so each complete reply belongs to the oldest entry,
   which gives that request's round trip. Round trips go into one HdrHistogram per command.

Some commands break the rule of one reply per request: `SUBSCRIBE` and friends, `MONITOR`,
`CLIENT REPLY OFF` and `PSYNC`. After one of them, the proxy keeps forwarding that connection's
bytes but stops timing it, once the replies it was already waiting for are in. Transactions are
fine: each queued command gets `QUEUED`, and `EXEC` gets one array. RESP3 push messages, such as
client-side caching invalidations, are recognised and never mistaken for replies. If Redis can't
be reached, each request gets `-ERR KeyLens can't reach Redis at ...` and the app's
connection stays open.

### Checked: the same replies, byte for byte

`RealRedisTest` starts its own `redis-server` and sends 80 commands, first straight to Redis and
then through the proxy, one at a time and then as a single pipeline. They cover every RESP2 reply
type, transactions, Lua scripts, `SELECT`, blocking pops and a 280 KB value that looks like RESP
inside. Every reply matches byte for byte. The same test does RESP3, using `DEBUG PROTOCOL` to get
each type on demand (maps, sets, doubles, big numbers, attributes, pushes), and checks that
pub/sub, `MONITOR`, `CLIENT REPLY OFF`, `BLPOP` and `QUIT` behave exactly as they do without the
proxy. `ProxyServerTest` covers the rest against phase 1's toy server, so it runs anywhere: requests
cut at awkward byte boundaries, 5 MB of replies to a client that reads slowly, a 3 MB request, many
clients at once, and Redis being down.

### What the proxy costs

`./scripts/proxy-bench.sh` measures with and without the proxy, with Redis, the proxy and the load
generator each pinned to their own cores. The median of 5 runs on a shared 4-core cloud container,
with Redis 7.0.15:

| Test | Direct to Redis | Through the proxy | Difference |
| --- | --- | --- | --- |
| GET latency p50, 1 client | 38 µs | 80 µs | +42 µs |
| GET latency p99, 1 client | 68 µs | 134 µs | +66 µs |
| GET latency p99.9, 1 client | 114 µs | 451 µs | +337 µs |
| SET latency p50, 1 client | 34 µs | 70 µs | +36 µs |
| SET latency p99, 1 client | 64 µs | 136 µs | +72 µs |
| GET latency p50, 50 clients | 231 µs | 751 µs | +520 µs |
| GET latency p99, 50 clients | 487 µs | 1423 µs | +936 µs |
| GET throughput, 50 clients | 106,360/s | 63,484/s | -40% |
| SET throughput, 50 clients | 96,712/s | 54,407/s | -44% |
| GET throughput, 50 clients, pipeline 16 | 1,923,077/s | 1,146,789/s | -40% |
| SET throughput, 50 clients, pipeline 16 | 1,683,502/s | 888,099/s | -47% |

- **Latency with one client.** The proxy adds 42 µs at the median, which doubles the round trip.
  Straight to Redis, a request makes two hops between processes, there and back, in 38 µs. Through
  the proxy it makes four, in 80 µs. So nearly all the added time is the two extra hops, largely
  the cost of waking a sleeping thread on another core, which is slow in a virtual machine.
- **The tail.** p99.9 grows the most, and also varies the most between runs: 451 µs in the median
  above, 206 µs in a later run. Garbage collection isn't the cause: the proxy paused once, for
  2 ms, in 240,000 requests.
- **Throughput without pipelining.** 40 to 44% below Redis. The proxy reads and writes on both
  sides, so it makes twice as many socket calls per request as Redis does. `strace` shows that
  nothing is wasted: exactly 4 socket calls per request, and about 25 requests handled per
  `epoll_wait`. On one thread, the system calls themselves are the limit. With 50 clients the
  requests queue for that thread, which is why the 50-client latency grows so much more.
- **Throughput with pipelining.** Down by the same share. Pipelining lets Redis and the proxy alike
  share each socket call among 16 requests (`strace`: 4 calls per batch of 16), so the proxy still
  makes twice as many calls per request.
- Numbers on a shared machine swing by 30% or more between runs. Compare only runs made on the
  same machine.

Next steps for performance, with targets set from these numbers:

1. **One event loop per core**, each owning its own connections, so throughput grows with cores.
   Target: within 10% of Redis's throughput at 50 clients.
2. **Spin briefly before sleeping**, as an option since it keeps a core busy, so a reply that
   arrives within microseconds doesn't pay for a thread wakeup. Target: halve the latency added
   with one client, to about 20 µs.
3. **Share Redis connections between clients**, so one write carries many clients' requests.

### Design choices worth explaining in an interview

- **Why a proxy at all?** Redis only counts hits and misses for the whole server. A proxy sees
  every key and every reply, with no change to the app but its port, and works for any client
  library in any language.
- **Why frame instead of parse?** Parsing would copy every argument into new arrays. Framing reads
  only lengths and a few bytes, so forwarding costs the same for a 10-byte value and a 100 MB one.
- **How do replies stay matched to pipelined requests?** Redis answers each connection in order,
  so a FIFO per connection is enough. The tests check it with pipelines of 80 mixed commands.
- **What breaks one reply per request, and what happens then?** See above: the proxy notices the
  command and stops timing that connection, but never stops forwarding it.
- **Why not unlimited buffers?** A slow reader would make the proxy hold everything Redis sends.
  With fixed buffers, TCP flow control slows the sender instead.
- **Why a separate benchmark tool?** redis-benchmark records latency in 8-microsecond steps at
  these speeds, and the proxy's cost is a few of those steps.

## Phase 1: a tiny Redis

A small Redis-compatible server, strings only, that `redis-cli` and `redis-benchmark` can talk to:

```bash
java -jar build/libs/keylens.jar             # listens on 127.0.0.1:6380
redis-cli -p 6380                            # or: java -jar build/libs/keylens.jar cli
```

Supported commands: `PING`, `ECHO`, `SET` (with `EX`, `PX`, `NX`, `XX`), `GET`, `MGET`, `DEL`,
`EXISTS`, `INCR`, `TTL`, `PTTL`, `DBSIZE`, and `CONFIG GET` for the two settings `redis-benchmark`
asks about. Error messages match Redis's wording. On Linux, macOS or WSL, `./scripts/try-it.sh`
starts the server, sends a few commands through `redis-cli` and stops it.

### How a request flows

1. `EventLoopServer` waits on a Java NIO `Selector` until some socket is ready.
2. It reads up to 16 KB from that socket into one buffer shared by all clients.
3. `RespParser` turns the bytes into commands. When a command is cut off at the end of a read,
   the parser remembers where it stopped and carries on with the next read, so nothing is
   parsed twice.
4. `ToyRedis` runs each command against a plain `HashMap`. No locks are needed, because only the
   event-loop thread ever touches it.
5. The replies pile up in that client's `ReplyWriter` and go out in one `write()` call. If the
   socket is full, the rest is sent when it drains.
6. Between batches, the loop checks its timer. Every 100 ms it runs active expiry, on the same
   thread, so that needs no locks either. `select()` gets a timeout, so the timer runs even when
   no client sends anything.

### Design choices

- **One thread, no locks.** Same model as Redis: commands never wait for each other's locks,
  and the code stays simple. The cost is that one slow command delays everyone.
- **Pipelining for free.** Every complete command in a read runs before any reply is written,
  so 16 pipelined commands cost one read and one write instead of 16 of each.
- **Incremental, binary-safe parsing.** Keys and values stay `byte[]`; a value may even contain
  `\r\n`, since only its length prefix says where it ends.
- **One shared read buffer.** Possible only because the parser consumes every byte it is given.
- **Backpressure.** A client that stops reading its replies is cut off at 64 MB, like Redis's
  output buffer limit.
- **Localhost by default.** There is no password, so the server binds to `127.0.0.1` unless you
  pass `--bind`. The proxy does the same.
- **Two kinds of expiry, as in Redis.** Lazy expiry deletes an expired key when a command next
  touches it, which costs nothing extra. Active expiry finds the expired keys nobody touches
  again: ten times a second it samples 20 keys that have a TTL, deletes the expired ones, and
  samples again while more than 25% of a sample had expired. It stops after 25 ms per run, so a
  wave of expirations can't keep clients waiting. The cost is that an expired key can stay in
  memory for a short while, which `DBSIZE` shows, as it does in Redis.

### First benchmark

`./scripts/bench.sh` runs `redis-benchmark` (50 clients, 500,000 requests) against this server
and against real Redis on the same machine. Two runs on a shared 4-core cloud container gave:

| Test | Toy server (requests/s) | Real Redis 7.0.15 (requests/s) |
| --- | --- | --- |
| SET, no pipelining | 90,000 to 91,000 | 91,000 to 102,000 |
| GET, no pipelining | 99,000 to 102,000 | 100,000 to 103,000 |
| SET, pipeline 16 | 1.25M to 1.75M | 0.83M to 1.26M |
| GET, pipeline 16 | 1.31M to 1.58M | 0.91M to 1.28M |

Don't claim "faster than Redis": the toy skips most of what Redis does per command (persistence,
statistics, eviction, ACLs, keyspace notifications). What the numbers show is that without
pipelining both servers wait on the network, and with pipelining throughput jumps 9 to 19 times,
because many commands share each system call. These runs were made before active expiry was
added; a plain `SET` or `GET` still does the same map operations, but re-run before quoting them.

### The three exercises, done

Each has tests in `ToyRedisTest`.

1. **`TTL` and `PTTL`.** `-2` if the key is missing (or has expired), `-1` if it never expires,
   otherwise the time left. `PTTL` gives exact milliseconds. `TTL` rounds to the nearest second,
   as Redis does, so 2.5 s left shows as `3`.
2. **Active expiry.** Keys with a TTL are also kept in a `RandomKeySet`: a list for picking a
   random key in O(1), plus a map from each key to its slot in the list, so a removal moves the
   last key into the freed slot. (Java's `HashSet` can't return a random member without walking
   it.) Every change to the keyspace goes through `store()` and `delete()`, which keep that set
   in step: a plain `SET` clears a TTL, `INCR` keeps one, and `DEL` and lazy expiry remove one.
   `EventLoopServer` takes an optional timer task and calls `select(timeout)` with the time left
   until the timer is due, then runs the task between batches of commands. `Main` passes it
   `ToyRedis::activeExpireCycle` every 100 ms.
3. **`MGET key [key ...]`.** One array reply with a value or a nil for each key, in order. A
   repeated key appears twice, as in Redis.

`DBSIZE` was added too, because without it there is no way to see active expiry from the outside:
it counts keys that have expired but have not been deleted yet, as Redis's does. Try it:

```text
127.0.0.1:6380> SET temp x PX 200
OK
127.0.0.1:6380> DBSIZE
(integer) 1
# wait a moment, without touching temp
127.0.0.1:6380> DBSIZE
(integer) 0
```

## On Windows

PowerShell can't run the `.sh` scripts, and Redis has no official Windows build. Everything in the
jar runs on Windows, though:

```powershell
.\gradlew.bat test
.\gradlew.bat jar
java -jar build\libs\keylens.jar                                      # window 1: the toy server
java -jar build\libs\keylens.jar proxy --upstream 127.0.0.1:6380     # window 2: the proxy in front of it
java -jar build\libs\keylens.jar cli -p 6390                         # window 3: a client
```

For a real Redis, the scripts and `redis-benchmark`, set up WSL (Ubuntu running inside Windows)
once:

1. Open PowerShell as administrator, run `wsl --install`, then restart Windows.
2. Open Ubuntu from the Start menu, choose a user name and password, then install Java and Redis:
   `sudo apt update && sudo apt install -y openjdk-21-jdk redis-server redis-tools git`
3. Make sure Redis is running with `sudo service redis-server start`. Windows reaches it at
   `127.0.0.1:6379`, so `java -jar build\libs\keylens.jar proxy` in PowerShell now works too.
4. To run the scripts, clone the project into your Ubuntu home folder:

   ```bash
   git clone https://github.com/Vaibhavk0202/KeyLens.git ~/KeyLens
   cd ~/KeyLens && ./scripts/try-proxy.sh
   ```

Work from `~/KeyLens` rather than a Windows folder under `/mnt/c/...`, where Gradle builds are
much slower. VS Code can open the folder with its WSL extension: run `code .` in the Ubuntu window.

## Layout

```text
src/main/java/keylens/
  Main.java                    command-line entry point: proxy, toy server, cli or bench
  proxy/ProxyServer.java       the proxy's event loop: accepts apps, opens their Redis connections
  proxy/ProxySession.java      one app connection and its Redis connection: buffers, framing, timing
  proxy/InFlight.java          FIFO of requests waiting for replies
  proxy/CommandTable.java      command names to small ids, with no String per request
  proxy/ProxyStats.java        counts and latency histograms per command
  proxy/PassThroughReason.java why a connection stopped being timed
  proxy/ProxyMain.java         the proxy's command-line options
  resp/RequestFramer.java      finds where each request ends, without copying it
  resp/ReplyFramer.java        finds where each reply ends, RESP2 and RESP3
  resp/RespParser.java         phase 1's incremental request parser
  resp/ReplyWriter.java        phase 1's buffered reply encoder
  server/EventLoopServer.java  phase 1's single-threaded NIO server
  toy/ToyRedis.java            phase 1's commands and keyspace
  toy/RandomKeySet.java        set with O(1) random pick, for sampling keys that have a TTL
  cli/Cli.java                 redis-cli stand-in
  bench/LatencyBench.java      microsecond latency measurement
src/test/java/keylens/         unit tests, socket-level tests, and RealRedisTest
scripts/                       try-proxy.sh, proxy-bench.sh, try-it.sh and bench.sh
```

## Next: phase 3

Per-prefix stats. The event loop hands a small record per request to an analytics thread through a
ring buffer, never waiting on it. That thread normalizes key prefixes (`user:1042:cart` becomes
`user:{id}:cart`) and counts hits, misses and latency per prefix, with a small JSON API to read
them. Done when per-prefix hit rates match a hand count on a scripted workload.
