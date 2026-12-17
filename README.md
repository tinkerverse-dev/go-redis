# go-redis

A concurrent in-memory Redis-compatible server implemented in pure Go with RESP v2 protocol framing, multi-type collections, TTL expiration, Append-Only File (AOF) persistence, and `MULTI`/`EXEC` transactions.

Each client connection runs over a standard TCP socket, parsing streaming RESP v2 arrays and dispatching commands safely against a mutex-guarded store. Mutations optionally append directly to an AOF file and replay cleanly after restart.

## Architecture

```text
cmd/goredis/
`-- main.go          # TCP listener CLI with optional AOF path
pkg/resp/
`-- resp.go          # Streaming RESP v2 reader and encoder (+, -, :, $, *, null)
pkg/store/
|-- store.go         # Thread-safe Strings, Lists, Hashes, Sets, TTL clock
`-- aof.go           # Append-Only File writer and startup replay
pkg/server/
|-- server.go        # Concurrent TCP server, command router, MULTI/EXEC queues
`-- server_test.go   # Concurrency (-race), loopback TCP, TTL, and AOF recovery tests
```

## Quick Start

```bash
go test -race -v ./...
go run ./cmd/goredis --addr 127.0.0.1:6379
```

## Scope Boundaries

Pub/Sub channels, Lua scripting, and cluster sharding are intentionally omitted so RESP parsing, atomic data structures, transactions, and AOF durability remain self-contained.

## License

MIT License. See [LICENSE](LICENSE).
