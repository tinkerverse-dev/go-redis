package store

import (
	"fmt"
	"math"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/tinkerverse-dev/go-redis/pkg/resp"
)

func TestStoreStringsOptionsAndIncrOverflow(t *testing.T) {
	now := time.Unix(1700000000, 0)
	s := New(func() time.Time { return now })

	if v := s.Exec([]string{"PING"}); v.Str != "PONG" {
		t.Fatalf("unexpected PING: %+v", v)
	}
	if v := s.Exec([]string{"PING", "hi"}); v.Str != "hi" {
		t.Fatalf("unexpected PING msg: %+v", v)
	}
	if v := s.Exec([]string{"ECHO", "abc"}); v.Str != "abc" {
		t.Fatalf("unexpected ECHO: %+v", v)
	}

	// SET NX / XX / EX / PX / syntax errors
	if v := s.Exec([]string{"SET", "k", "v1", "XX"}); !v.Null {
		t.Fatalf("expected XX on missing key to return null, got %+v", v)
	}
	if v := s.Exec([]string{"SET", "k", "v1", "NX", "PX", "500"}); v.Str != "OK" {
		t.Fatalf("SET NX PX failed: %+v", v)
	}
	if v := s.Exec([]string{"SET", "k", "v2", "NX"}); !v.Null {
		t.Fatalf("expected NX on existing key to return null, got %+v", v)
	}
	if v := s.Exec([]string{"SET", "k", "v2", "XX"}); v.Str != "OK" {
		t.Fatalf("SET XX failed: %+v", v)
	}
	for _, bad := range [][]string{
		{"SET", "k"},
		{"SET", "k", "v", "EX"},
		{"SET", "k", "v", "EX", "0"},
		{"SET", "k", "v", "PX", "-5"},
		{"SET", "k", "v", "NX", "XX"},
		{"SET", "k", "v", "UNKNOWN"},
		{"SET", "k", "v", "EX", strconv.FormatInt(math.MaxInt64, 10)},
		{"SET", "k", "v", "PX", strconv.FormatInt(math.MaxInt64, 10)},
	} {
		if v := s.Exec(bad); v.Kind != resp.ErrorKind {
			t.Fatalf("expected error for %v, got %+v", bad, v)
		}
	}

	// INCR / DECR + overflow + non-integer
	if v := s.Exec([]string{"INCR", "ctr"}); v.Int != 1 {
		t.Fatalf("INCR missing: %+v", v)
	}
	if v := s.Exec([]string{"DECR", "ctr"}); v.Int != 0 {
		t.Fatalf("DECR: %+v", v)
	}
	s.Exec([]string{"SET", "max", strconv.FormatInt(math.MaxInt64, 10)})
	if v := s.Exec([]string{"INCR", "max"}); v.Kind != resp.ErrorKind {
		t.Fatalf("expected overflow error on MaxInt64, got %+v", v)
	}
	s.Exec([]string{"SET", "min", strconv.FormatInt(math.MinInt64, 10)})
	if v := s.Exec([]string{"DECR", "min"}); v.Kind != resp.ErrorKind {
		t.Fatalf("expected overflow error on MinInt64, got %+v", v)
	}
	s.Exec([]string{"SET", "word", "notnum"})
	if v := s.Exec([]string{"INCR", "word"}); v.Kind != resp.ErrorKind {
		t.Fatalf("expected non-integer error, got %+v", v)
	}
}

func TestStoreTTLExpiryPersistAndKeys(t *testing.T) {
	now := time.Unix(1700000000, 0)
	s := New(func() time.Time { return now })

	s.Exec([]string{"SET", "a:1", "one"})
	s.Exec([]string{"SET", "a:2", "two", "EX", "10"})
	s.Exec([]string{"SET", "b:1", "three"})

	if v := s.Exec([]string{"TTL", "missing"}); v.Int != -2 {
		t.Fatalf("expected TTL -2 for missing, got %+v", v)
	}
	if v := s.Exec([]string{"TTL", "a:1"}); v.Int != -1 {
		t.Fatalf("expected TTL -1 for persistent key, got %+v", v)
	}
	if v := s.Exec([]string{"TTL", "a:2"}); v.Int != 10 {
		t.Fatalf("expected TTL 10, got %+v", v)
	}
	if v := s.Exec([]string{"PERSIST", "a:2"}); v.Int != 1 {
		t.Fatalf("expected PERSIST 1, got %+v", v)
	}
	if v := s.Exec([]string{"TTL", "a:2"}); v.Int != -1 {
		t.Fatalf("expected TTL -1 after PERSIST, got %+v", v)
	}
	if v := s.Exec([]string{"EXPIRE", "a:2", "5"}); v.Int != 1 {
		t.Fatalf("EXPIRE failed: %+v", v)
	}
	now = now.Add(6 * time.Second)
	if v := s.Exec([]string{"EXISTS", "a:1", "a:2", "b:1"}); v.Int != 2 {
		t.Fatalf("expected 2 live keys after expiry, got %+v", v)
	}
	keys := s.Exec([]string{"KEYS", "a:*"})
	if len(keys.Array) != 1 || keys.Array[0].Str != "a:1" {
		t.Fatalf("unexpected KEYS a:*: %+v", keys)
	}
	if v := s.Exec([]string{"EXPIRE", "b:1", strconv.FormatInt(math.MaxInt64, 10)}); v.Kind != resp.ErrorKind {
		t.Fatalf("expected EXPIRE overflow error, got %+v", v)
	}
	if v := s.Exec([]string{"EXPIRE", "b:1", "0"}); v.Int != 1 {
		t.Fatalf("EXPIRE <=0 should delete key: %+v", v)
	}
	if v := s.Exec([]string{"GET", "b:1"}); !v.Null {
		t.Fatalf("expected b:1 deleted after EXPIRE 0")
	}
}

func TestStoreCollectionsEmptyCleanupAndWrongType(t *testing.T) {
	s := New(nil)

	// Lists
	s.Exec([]string{"LPUSH", "l", "a", "b"})
	s.Exec([]string{"RPUSH", "l", "c"})
	rng := s.Exec([]string{"LRANGE", "l", "0", "-1"})
	if len(rng.Array) != 3 || rng.Array[0].Str != "b" || rng.Array[2].Str != "c" {
		t.Fatalf("unexpected list order: %+v", rng)
	}
	if v := s.Exec([]string{"TYPE", "l"}); v.Str != "list" {
		t.Fatalf("expected TYPE list, got %+v", v)
	}
	if v := s.Exec([]string{"GET", "l"}); v.Kind != resp.ErrorKind {
		t.Fatalf("expected WRONGTYPE on GET list, got %+v", v)
	}
	s.Exec([]string{"LPOP", "l"})
	s.Exec([]string{"RPOP", "l"})
	s.Exec([]string{"LPOP", "l"})
	if v := s.Exec([]string{"EXISTS", "l"}); v.Int != 0 {
		t.Fatalf("expected empty list key to be cleaned up, got %+v", v)
	}

	// Hashes
	s.Exec([]string{"HSET", "h", "f1", "v1", "f2", "v2"})
	all := s.Exec([]string{"HGETALL", "h"})
	if len(all.Array) != 4 || all.Array[0].Str != "f1" || all.Array[3].Str != "v2" {
		t.Fatalf("unexpected HGETALL: %+v", all)
	}
	s.Exec([]string{"HDEL", "h", "f1", "f2"})
	if v := s.Exec([]string{"EXISTS", "h"}); v.Int != 0 {
		t.Fatalf("expected empty hash key to be cleaned up, got %+v", v)
	}

	// Sets
	s.Exec([]string{"SADD", "set1", "x", "y", "x"})
	if v := s.Exec([]string{"HGET", "set1", "x"}); v.Kind != resp.ErrorKind {
		t.Fatalf("expected WRONGTYPE on HGET set, got %+v", v)
	}
	s.Exec([]string{"SREM", "set1", "x", "y"})
	if v := s.Exec([]string{"EXISTS", "set1"}); v.Int != 0 {
		t.Fatalf("expected empty set key to be cleaned up, got %+v", v)
	}

	if v := s.Exec([]string{"UNKNOWNCMD"}); v.Kind != resp.ErrorKind {
		t.Fatalf("expected unknown command error, got %+v", v)
	}
	if !IsMutating("SET") || IsMutating("GET") {
		t.Fatal("IsMutating classification mismatch")
	}
}

func TestStoreConcurrentExecRaceSafe(t *testing.T) {
	s := New(nil)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				s.Exec([]string{"INCR", "total"})
				s.Exec([]string{"HSET", "stats", fmt.Sprintf("w%d", id), strconv.Itoa(i)})
				s.Exec([]string{"SADD", "workers", fmt.Sprintf("w%d", id)})
				s.Exec([]string{"GET", "total"})
			}
		}(g)
	}
	wg.Wait()
	if v := s.Exec([]string{"GET", "total"}); v.Str != "320" {
		t.Fatalf("expected 320, got %+v", v)
	}
}
