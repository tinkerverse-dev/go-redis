package server_test

import (
	"bufio"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/tinkerverse-dev/go-redis/pkg/resp"
	"github.com/tinkerverse-dev/go-redis/pkg/server"
	"github.com/tinkerverse-dev/go-redis/pkg/store"
)

func roundTrip(t *testing.T, conn net.Conn, r *bufio.Reader, args ...string) resp.Value {
	t.Helper()
	if _, err := conn.Write(resp.CommandArray(args...)); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	v, err := resp.ReadValue(r)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	return v
}

func startTestServer(t *testing.T, nowFn func() time.Time, aofPath string) (*server.Server, string) {
	t.Helper()
	var aof *store.AOF
	var err error
	if aofPath != "" {
		aof, err = store.OpenAOF(aofPath)
		if err != nil {
			t.Fatalf("OpenAOF: %v", err)
		}
	}
	srv, err := server.New(store.New(nowFn), aof)
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	go func() { _ = srv.ListenAndServe("127.0.0.1:0") }()
	for i := 0; i < 50; i++ {
		if addr := srv.Addr(); addr != "" {
			return srv, addr
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("server did not bind listener")
	return nil, ""
}

func TestDataStructuresTTLAndTransactions(t *testing.T) {
	now := time.Unix(1700000000, 0)
	var mu sync.Mutex
	srv, addr := startTestServer(t, func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}, "")
	defer func() { _ = srv.Close() }()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()
	r := bufio.NewReader(conn)

	if v := roundTrip(t, conn, r, "SET", "k", "v1", "EX", "5"); v.Str != "OK" {
		t.Fatalf("unexpected SET reply: %+v", v)
	}
	if v := roundTrip(t, conn, r, "GET", "k"); v.Str != "v1" {
		t.Fatalf("expected v1, got %+v", v)
	}

	mu.Lock()
	now = now.Add(6 * time.Second)
	mu.Unlock()
	if v := roundTrip(t, conn, r, "GET", "k"); !v.Null {
		t.Fatalf("expected expired key to return null, got %+v", v)
	}

	roundTrip(t, conn, r, "RPUSH", "nums", "a", "b", "c")
	rng := roundTrip(t, conn, r, "LRANGE", "nums", "0", "-1")
	if len(rng.Array) != 3 || rng.Array[1].Str != "b" {
		t.Fatalf("unexpected LRANGE: %+v", rng)
	}

	roundTrip(t, conn, r, "HSET", "user:1", "name", "alice", "role", "admin")
	if v := roundTrip(t, conn, r, "HGET", "user:1", "role"); v.Str != "admin" {
		t.Fatalf("unexpected HGET: %+v", v)
	}

	roundTrip(t, conn, r, "SADD", "tags", "go", "net", "go")
	if v := roundTrip(t, conn, r, "SMEMBERS", "tags"); len(v.Array) != 2 {
		t.Fatalf("unexpected SMEMBERS: %+v", v)
	}

	// MULTI/EXEC batch and error paths
	if v := roundTrip(t, conn, r, "EXEC"); v.Kind != resp.ErrorKind {
		t.Fatalf("expected EXEC without MULTI error, got %+v", v)
	}
	if v := roundTrip(t, conn, r, "DISCARD"); v.Kind != resp.ErrorKind {
		t.Fatalf("expected DISCARD without MULTI error, got %+v", v)
	}
	if v := roundTrip(t, conn, r, "MULTI"); v.Str != "OK" {
		t.Fatalf("MULTI failed: %+v", v)
	}
	if v := roundTrip(t, conn, r, "MULTI"); v.Kind != resp.ErrorKind {
		t.Fatalf("expected nested MULTI error, got %+v", v)
	}
	roundTrip(t, conn, r, "SET", "discarded", "no")
	if v := roundTrip(t, conn, r, "DISCARD"); v.Str != "OK" {
		t.Fatalf("DISCARD failed: %+v", v)
	}
	if v := roundTrip(t, conn, r, "GET", "discarded"); !v.Null {
		t.Fatalf("DISCARD should not execute queued commands, got %+v", v)
	}

	roundTrip(t, conn, r, "MULTI")
	roundTrip(t, conn, r, "SET", "txk", "10")
	roundTrip(t, conn, r, "INCR", "txk")
	execRes := roundTrip(t, conn, r, "EXEC")
	if len(execRes.Array) != 2 || execRes.Array[1].Int != 11 {
		t.Fatalf("unexpected EXEC output: %+v", execRes)
	}
}

func TestMalformedRESPPipeliningAndGracefulClose(t *testing.T) {
	srv, addr := startTestServer(t, nil, "")

	// Pipelined commands in one write
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	r := bufio.NewReader(conn)
	pipe := append(resp.CommandArray("SET", "p", "1"), resp.CommandArray("GET", "p")...)
	if _, err := conn.Write(pipe); err != nil {
		t.Fatalf("write pipeline: %v", err)
	}
	if v, err := resp.ReadValue(r); err != nil || v.Str != "OK" {
		t.Fatalf("pipeline reply 1: %+v (err=%v)", v, err)
	}
	if v, err := resp.ReadValue(r); err != nil || v.Str != "1" {
		t.Fatalf("pipeline reply 2: %+v (err=%v)", v, err)
	}

	// Malformed RESP returns an error frame and closes connection
	badConn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial badConn: %v", err)
	}
	defer badConn.Close()
	_, _ = badConn.Write([]byte("$abc\r\n"))
	br := bufio.NewReader(badConn)
	if v, err := resp.ReadValue(br); err != nil || v.Kind != resp.ErrorKind {
		t.Fatalf("expected error reply for malformed RESP, got %+v (err=%v)", v, err)
	}

	// Array with null/integer element must be rejected as protocol error
	_, _ = conn.Write([]byte("*2\r\n$-1\r\n$1\r\na\r\n"))
	if v, err := resp.ReadValue(r); err != nil || v.Kind != resp.ErrorKind {
		t.Fatalf("expected error reply for null command argument, got %+v (err=%v)", v, err)
	}

	// Keep conn open and idle; Server.Close() must not deadlock
	done := make(chan error, 1)
	go func() {
		done <- srv.Close()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Server.Close deadlocked with an active idle client connection")
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("second Close should be idempotent, got %v", err)
	}
	_ = conn.Close()
}

func TestConcurrentClientsAndAOFPersistence(t *testing.T) {
	aofPath := filepath.Join(t.TempDir(), "appendonly.aof")
	srv1, addr1 := startTestServer(t, nil, aofPath)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			conn, err := net.Dial("tcp", addr1)
			if err != nil {
				t.Errorf("dial failed: %v", err)
				return
			}
			defer conn.Close()
			r := bufio.NewReader(conn)
			for i := 0; i < 15; i++ {
				roundTrip(t, conn, r, "INCR", "shared_counter")
				roundTrip(t, conn, r, "SET", fmt.Sprintf("worker:%d:%d", id, i), "ok")
			}
		}(g)
	}
	wg.Wait()
	_ = srv1.Close()

	srv2, addr2 := startTestServer(t, nil, aofPath)
	defer func() { _ = srv2.Close() }()
	conn, err := net.Dial("tcp", addr2)
	if err != nil {
		t.Fatalf("dial srv2 failed: %v", err)
	}
	defer conn.Close()
	r := bufio.NewReader(conn)
	if v := roundTrip(t, conn, r, "GET", "shared_counter"); v.Str != "120" {
		t.Fatalf("expected AOF-recovered counter 120, got %+v", v)
	}
}
