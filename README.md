# KeyLens, phase 1: a tiny Redis in Java

KeyLens will be a proxy that sits between an app and Redis and explains cache problems,
such as a key prefix that uses a lot of memory but rarely gets hits. Phase 1 is the practice
step: a small Redis-compatible server, strings only, that `redis-cli` and `redis-benchmark` can
talk to. Its RESP parser, reply writer and event loop are the parts the proxy will reuse.

## Run it

You need Java 21 or newer. Gradle downloads itself through the wrapper.

```bash
./gradlew test                              # 38 tests
./gradlew jar
java -jar build/libs/keylens.jar            # listens on 127.0.0.1:6380
```

In another terminal (on Windows, use `gradlew.bat` above):

```bash
redis-cli -p 6380
127.0.0.1:6380> SET greeting "hello world"
OK
127.0.0.1:6380> GET greeting
"hello world"
```

Or run `./scripts/try-it.sh`, which starts the server, sends a few commands and stops it.

Supported commands: `PING`, `ECHO`, `SET` (with `EX`, `PX`, `NX`, `XX`), `GET`, `MGET`, `DEL`,
`EXISTS`, `INCR`, `TTL`, `PTTL`, `DBSIZE`, and `CONFIG GET` for the two settings `redis-benchmark`
asks about. Error messages match Redis's wording.

## How a request flows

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

## Design choices worth explaining in an interview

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
  pass `--bind`.
- **Two kinds of expiry, as in Redis.** Lazy expiry deletes an expired key when a command next
  touches it, which costs nothing extra. Active expiry finds the expired keys nobody touches
  again: ten times a second it samples 20 keys that have a TTL, deletes the expired ones, and
  samples again while more than 25% of a sample had expired. It stops after 25 ms per run, so a
  wave of expirations can't keep clients waiting. The cost is that an expired key can stay in
  memory for a short while, which `DBSIZE` shows, as it does in Redis.

## First benchmark

`./scripts/bench.sh` runs `redis-benchmark` (50 clients, 500,000 requests) against this server
and against real Redis on the same machine. Two runs on a shared 4-core cloud container gave:

| Test | Toy server (requests/s) | Real Redis 7.0.15 (requests/s) |
| --- | --- | --- |
| SET, no pipelining | 90,000 to 91,000 | 91,000 to 102,000 |
| GET, no pipelining | 99,000 to 102,000 | 100,000 to 103,000 |
| SET, pipeline 16 | 1.25M to 1.75M | 0.83M to 1.26M |
| GET, pipeline 16 | 1.31M to 1.58M | 0.91M to 1.28M |

Read these carefully before quoting them:

- **Don't claim "faster than Redis".** The toy skips most of what Redis does per command
  (persistence, statistics, eviction, ACLs, keyspace notifications), so it has less work to do.
- **What they do show:** without pipelining, both servers spend their time waiting on the
  network, so they tie. With pipelining, throughput jumps 9 to 19 times, because many commands
  share each system call. That is the batching the event loop was built for.
- Numbers on a shared machine swing by 30% or more between runs. Compare only runs made on the
  same machine, and re-run on your own laptop.
- These runs were made before active expiry was added. A plain `SET` or `GET` still does the
  same map operations as before, but re-run the script before quoting numbers for this version.

## The three exercises, done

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

```bash
127.0.0.1:6380> SET temp x PX 200
OK
127.0.0.1:6380> DBSIZE
(integer) 1
# wait a moment, without touching temp
127.0.0.1:6380> DBSIZE
(integer) 0
```

## Layout

```text
src/main/java/keylens/
  Main.java                  command-line entry point
  resp/RespParser.java       incremental RESP2 request parser
  resp/ReplyWriter.java      buffered RESP2 reply encoder
  server/EventLoopServer.java single-threaded NIO server
  server/Connection.java     per-client state
  toy/ToyRedis.java          the commands and the keyspace
  toy/Key.java               binary-safe key with a cached hash
  toy/RandomKeySet.java      set with O(1) random pick, for sampling keys that have a TTL
src/test/java/keylens/       unit tests, plus socket-level tests of the running server
scripts/                     try-it.sh and bench.sh
```

## Next: phase 2

The pass-through proxy. Each app connection gets a second socket to a real Redis. Requests are
framed (found and measured, not executed) and forwarded unchanged, replies come back the same
way, and the first number to record is how much latency the proxy adds.
