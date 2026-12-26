# go-redis

[![CI](https://github.com/tinkerverse-dev/go-redis/actions/workflows/ci.yml/badge.svg)](https://github.com/tinkerverse-dev/go-redis/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A concurrent in-memory Redis-compatible server written in pure Go (zero third-party modules) supporting streaming RESP v2 framing, Strings/Lists/Hashes/Sets, lazy TTL expiration, Append-Only File (AOF) persistence with startup replay, and atomic `MULTI`/`EXEC`/`DISCARD` transactions.

## Architecture

```text
  TCP Client (RESP v2 / inline)
         |
         v
  pkg/resp/resp.go       Streaming parser & encoder (+, -, :, $, *, null, size caps)
         |
         v
  pkg/server/server.go   Goroutine-per-connection loop, connection tracking for clean
         |               Close(), per-connection MULTI/EXEC queue under execMu lock
         +----------------------------+
         |                            |
         v                            v
  pkg/store/store.go           pkg/store/aof.go
  Mutex-guarded KV map         RESP-framed append-only log
  Strings, Lists, Hashes,      fsync on mutating writes +
  Sets, lazy TTL expiry        startup Replay() recovery
```

## Package Layout

```text
cmd/goredis/
|-- main.go            # TCP listener CLI (--addr, --aof) with signal shutdown
`-- main_test.go       # Flag parsing and startup/shutdown tests
pkg/resp/
|-- resp.go            # Bounded RESP v2 reader/encoder (+, -, :, $, *, inline)
`-- resp_test.go       # Round-trip and malformed/oversized wire frame tests
pkg/store/
|-- store.go           # Strings, Lists, Hashes, Sets, TTL, KEYS, TYPE, overflow guards
|-- aof.go             # Append-Only File writer and startup replay
|-- store_test.go      # Command semantics, WRONGTYPE, TTL, and -race concurrency tests
`-- aof_test.go        # Concurrent AOF append, replay, and truncated-tail error tests
pkg/server/
|-- server.go          # Concurrent TCP server, MULTI/EXEC isolation, active conn tracking
`-- server_test.go     # Loopback TCP, pipelining, malformed RESP, AOF restart, Close tests
```

## Supported Commands

- **Connection / Admin**: `PING`, `ECHO`, `FLUSHALL`, `TYPE`, `KEYS <glob>`
- **Strings & Counters**: `SET key val [EX sec | PX ms] [NX | XX]`, `GET`, `DEL`, `EXISTS`, `INCR`, `DECR`
- **Expiration**: `EXPIRE`, `TTL`, `PERSIST`
- **Lists**: `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`
- **Hashes**: `HSET`, `HGET`, `HDEL`, `HGETALL`
- **Sets**: `SADD`, `SREM`, `SMEMBERS`
- **Transactions**: `MULTI`, `EXEC`, `DISCARD`

## Quick Start

```bash
go test -count=1 -race -v ./...
go run ./cmd/goredis --addr 127.0.0.1:6379 --aof /tmp/appendonly.aof
```

Example wire session (RESP v2):

```text
Client -> *5\r\n$3\r\nSET\r\n$4\r\nuser\r\n$5\r\nalice\r\n$2\r\nEX\r\n$2\r\n30\r\n
Server <- +OK\r\n
Client -> *2\r\n$3\r\nGET\r\n$4\r\nuser\r\n
Server <- $5\r\nalice\r\n
```

## Design Trade-offs

- **Lazy TTL expiration**: Keys expire on access (`getValidLocked`) rather than running a periodic background reaper. This makes deterministic clock injection trivial for tests, at the cost of retaining unaccessed expired keys in memory until touched.
- **Per-command AOF fsync**: Mutating commands sync directly to disk in `AOF.Append`. This prioritizes durability on restart over high-throughput group-commit batching.
- **Transaction isolation**: `EXEC` holds an exclusive `execMu` write lock while executing queued commands, preventing interleaving from concurrent TCP clients without needing a single-threaded event loop.
- **Scope limits**: Pub/Sub, Lua scripting, AOF compaction (`BGREWRITEAOF`), and replication/clustering are omitted to keep the core server compact.

## License

MIT License. See [LICENSE](LICENSE).
