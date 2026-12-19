package store

import (
	"fmt"
	"math"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tinkerverse-dev/go-redis/pkg/resp"
)

type entryType int

const (
	typeString entryType = iota
	typeList
	typeHash
	typeSet
)

func (e entryType) String() string {
	switch e {
	case typeString:
		return "string"
	case typeList:
		return "list"
	case typeHash:
		return "hash"
	case typeSet:
		return "set"
	default:
		return "none"
	}
}

type item struct {
	kind     entryType
	str      string
	list     []string
	hash     map[string]string
	set      map[string]struct{}
	expireAt time.Time
	hasTTL   bool
}

// Store implements thread-safe Redis data structures with lazy TTL expiry.
type Store struct {
	mu    sync.RWMutex
	data  map[string]*item
	nowFn func() time.Time
}

// New creates a Store using the provided clock (or time.Now when nil).
func New(nowFn func() time.Time) *Store {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Store{
		data:  make(map[string]*item),
		nowFn: nowFn,
	}
}

func (s *Store) getValidLocked(key string) (*item, bool) {
	it, ok := s.data[key]
	if !ok {
		return nil, false
	}
	if it.hasTTL && !s.nowFn().Before(it.expireAt) {
		delete(s.data, key)
		return nil, false
	}
	return it, true
}

// IsMutating reports whether a command alters store state and belongs in an AOF log.
func IsMutating(cmd string) bool {
	switch strings.ToUpper(cmd) {
	case "SET", "DEL", "INCR", "DECR", "EXPIRE", "PERSIST", "FLUSHALL",
		"LPUSH", "RPUSH", "LPOP", "RPOP", "HSET", "HDEL", "SADD", "SREM":
		return true
	default:
		return false
	}
}

// Exec executes one command against the store and returns a typed RESP v2 reply.
func (s *Store) Exec(args []string) resp.Value {
	if len(args) == 0 {
		return resp.Value{Kind: resp.ErrorKind, Str: "ERR empty command"}
	}
	cmd := strings.ToUpper(args[0])
	s.mu.Lock()
	defer s.mu.Unlock()

	switch cmd {
	case "PING":
		if len(args) > 1 {
			return resp.Value{Kind: resp.BulkString, Str: args[1]}
		}
		return resp.Value{Kind: resp.SimpleString, Str: "PONG"}
	case "ECHO":
		if len(args) != 2 {
			return errWrongArgs(cmd)
		}
		return resp.Value{Kind: resp.BulkString, Str: args[1]}
	case "FLUSHALL":
		s.data = make(map[string]*item)
		return resp.Value{Kind: resp.SimpleString, Str: "OK"}
	case "TYPE":
		if len(args) != 2 {
			return errWrongArgs(cmd)
		}
		it, ok := s.getValidLocked(args[1])
		if !ok {
			return resp.Value{Kind: resp.SimpleString, Str: "none"}
		}
		return resp.Value{Kind: resp.SimpleString, Str: it.kind.String()}
	case "KEYS":
		if len(args) != 2 {
			return errWrongArgs(cmd)
		}
		pattern := args[1]
		var matched []string
		for k := range s.data {
			if _, ok := s.getValidLocked(k); !ok {
				continue
			}
			ok, err := path.Match(pattern, k)
			if err != nil {
				return resp.Value{Kind: resp.ErrorKind, Str: "ERR invalid pattern"}
			}
			if ok {
				matched = append(matched, k)
			}
		}
		sort.Strings(matched)
		arr := make([]resp.Value, len(matched))
		for i, k := range matched {
			arr[i] = resp.Value{Kind: resp.BulkString, Str: k}
		}
		return resp.Value{Kind: resp.ArrayKind, Array: arr}
	case "SET":
		if len(args) < 3 {
			return errWrongArgs(cmd)
		}
		var (
			hasTTL   bool
			expireAt time.Time
			onlyNX   bool
			onlyXX   bool
		)
		for i := 3; i < len(args); {
			opt := strings.ToUpper(args[i])
			switch opt {
			case "EX":
				if i+1 >= len(args) || hasTTL {
					return resp.Value{Kind: resp.ErrorKind, Str: "ERR syntax error"}
				}
				sec, err := strconv.ParseInt(args[i+1], 10, 64)
				if err != nil || sec <= 0 || sec > math.MaxInt64/int64(time.Second) {
					return resp.Value{Kind: resp.ErrorKind, Str: "ERR invalid expire time"}
				}
				hasTTL = true
				expireAt = s.nowFn().Add(time.Duration(sec) * time.Second)
				i += 2
			case "PX":
				if i+1 >= len(args) || hasTTL {
					return resp.Value{Kind: resp.ErrorKind, Str: "ERR syntax error"}
				}
				ms, err := strconv.ParseInt(args[i+1], 10, 64)
				if err != nil || ms <= 0 || ms > math.MaxInt64/int64(time.Millisecond) {
					return resp.Value{Kind: resp.ErrorKind, Str: "ERR invalid expire time"}
				}
				hasTTL = true
				expireAt = s.nowFn().Add(time.Duration(ms) * time.Millisecond)
				i += 2
			case "NX":
				if onlyXX {
					return resp.Value{Kind: resp.ErrorKind, Str: "ERR syntax error"}
				}
				onlyNX = true
				i++
			case "XX":
				if onlyNX {
					return resp.Value{Kind: resp.ErrorKind, Str: "ERR syntax error"}
				}
				onlyXX = true
				i++
			default:
				return resp.Value{Kind: resp.ErrorKind, Str: "ERR syntax error"}
			}
		}
		_, exists := s.getValidLocked(args[1])
		if (onlyNX && exists) || (onlyXX && !exists) {
			return resp.Value{Kind: resp.BulkString, Null: true}
		}
		s.data[args[1]] = &item{
			kind:     typeString,
			str:      args[2],
			hasTTL:   hasTTL,
			expireAt: expireAt,
		}
		return resp.Value{Kind: resp.SimpleString, Str: "OK"}
	case "GET":
		if len(args) != 2 {
			return errWrongArgs(cmd)
		}
		it, ok := s.getValidLocked(args[1])
		if !ok {
			return resp.Value{Kind: resp.BulkString, Null: true}
		}
		if it.kind != typeString {
			return errWrongType()
		}
		return resp.Value{Kind: resp.BulkString, Str: it.str}
	case "DEL":
		if len(args) < 2 {
			return errWrongArgs(cmd)
		}
		var removed int64
		for _, k := range args[1:] {
			if _, ok := s.getValidLocked(k); ok {
				delete(s.data, k)
				removed++
			}
		}
		return resp.Value{Kind: resp.IntegerKind, Int: removed}
	case "EXISTS":
		if len(args) < 2 {
			return errWrongArgs(cmd)
		}
		var count int64
		for _, k := range args[1:] {
			if _, ok := s.getValidLocked(k); ok {
				count++
			}
		}
		return resp.Value{Kind: resp.IntegerKind, Int: count}
	case "INCR", "DECR":
		if len(args) != 2 {
			return errWrongArgs(cmd)
		}
		delta := int64(1)
		if cmd == "DECR" {
			delta = -1
		}
		it, ok := s.getValidLocked(args[1])
		var cur int64
		if ok {
			if it.kind != typeString {
				return errWrongType()
			}
			v, err := strconv.ParseInt(it.str, 10, 64)
			if err != nil {
				return resp.Value{Kind: resp.ErrorKind, Str: "ERR value is not an integer or out of range"}
			}
			cur = v
		} else {
			it = &item{kind: typeString}
		}
		if (delta > 0 && cur == math.MaxInt64) || (delta < 0 && cur == math.MinInt64) {
			return resp.Value{Kind: resp.ErrorKind, Str: "ERR increment or decrement would overflow"}
		}
		cur += delta
		it.str = strconv.FormatInt(cur, 10)
		s.data[args[1]] = it
		return resp.Value{Kind: resp.IntegerKind, Int: cur}
	case "EXPIRE":
		if len(args) != 3 {
			return errWrongArgs(cmd)
		}
		sec, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil {
			return resp.Value{Kind: resp.ErrorKind, Str: "ERR value is not an integer"}
		}
		it, ok := s.getValidLocked(args[1])
		if !ok {
			return resp.Value{Kind: resp.IntegerKind, Int: 0}
		}
		if sec <= 0 {
			delete(s.data, args[1])
			return resp.Value{Kind: resp.IntegerKind, Int: 1}
		}
		if sec > math.MaxInt64/int64(time.Second) {
			return resp.Value{Kind: resp.ErrorKind, Str: "ERR invalid expire time"}
		}
		it.hasTTL = true
		it.expireAt = s.nowFn().Add(time.Duration(sec) * time.Second)
		return resp.Value{Kind: resp.IntegerKind, Int: 1}
	case "TTL":
		if len(args) != 2 {
			return errWrongArgs(cmd)
		}
		it, ok := s.getValidLocked(args[1])
		if !ok {
			return resp.Value{Kind: resp.IntegerKind, Int: -2}
		}
		if !it.hasTTL {
			return resp.Value{Kind: resp.IntegerKind, Int: -1}
		}
		rem := int64(it.expireAt.Sub(s.nowFn()).Seconds())
		if rem < 0 {
			rem = 0
		}
		return resp.Value{Kind: resp.IntegerKind, Int: rem}
	case "PERSIST":
		if len(args) != 2 {
			return errWrongArgs(cmd)
		}
		it, ok := s.getValidLocked(args[1])
		if !ok || !it.hasTTL {
			return resp.Value{Kind: resp.IntegerKind, Int: 0}
		}
		it.hasTTL = false
		it.expireAt = time.Time{}
		return resp.Value{Kind: resp.IntegerKind, Int: 1}
	case "LPUSH", "RPUSH":
		if len(args) < 3 {
			return errWrongArgs(cmd)
		}
		it, ok := s.getValidLocked(args[1])
		if !ok {
			it = &item{kind: typeList}
			s.data[args[1]] = it
		} else if it.kind != typeList {
			return errWrongType()
		}
		if cmd == "RPUSH" {
			it.list = append(it.list, args[2:]...)
		} else {
			for _, v := range args[2:] {
				it.list = append([]string{v}, it.list...)
			}
		}
		return resp.Value{Kind: resp.IntegerKind, Int: int64(len(it.list))}
	case "LPOP", "RPOP":
		if len(args) != 2 {
			return errWrongArgs(cmd)
		}
		it, ok := s.getValidLocked(args[1])
		if !ok {
			return resp.Value{Kind: resp.BulkString, Null: true}
		}
		if it.kind != typeList {
			return errWrongType()
		}
		if len(it.list) == 0 {
			return resp.Value{Kind: resp.BulkString, Null: true}
		}
		var out string
		if cmd == "LPOP" {
			out = it.list[0]
			it.list = it.list[1:]
		} else {
			out = it.list[len(it.list)-1]
			it.list = it.list[:len(it.list)-1]
		}
		if len(it.list) == 0 {
			delete(s.data, args[1])
		}
		return resp.Value{Kind: resp.BulkString, Str: out}
	case "LRANGE":
		if len(args) != 4 {
			return errWrongArgs(cmd)
		}
		it, ok := s.getValidLocked(args[1])
		if !ok {
			return resp.Value{Kind: resp.ArrayKind, Array: []resp.Value{}}
		}
		if it.kind != typeList {
			return errWrongType()
		}
		start, err1 := strconv.Atoi(args[2])
		stop, err2 := strconv.Atoi(args[3])
		if err1 != nil || err2 != nil {
			return resp.Value{Kind: resp.ErrorKind, Str: "ERR invalid range bounds"}
		}
		n := len(it.list)
		if start < 0 {
			start = n + start
		}
		if stop < 0 {
			stop = n + stop
		}
		if start < 0 {
			start = 0
		}
		if stop >= n {
			stop = n - 1
		}
		if start > stop || start >= n {
			return resp.Value{Kind: resp.ArrayKind, Array: []resp.Value{}}
		}
		arr := make([]resp.Value, 0, stop-start+1)
		for i := start; i <= stop; i++ {
			arr = append(arr, resp.Value{Kind: resp.BulkString, Str: it.list[i]})
		}
		return resp.Value{Kind: resp.ArrayKind, Array: arr}
	case "HSET":
		if len(args) < 4 || (len(args)-2)%2 != 0 {
			return errWrongArgs(cmd)
		}
		it, ok := s.getValidLocked(args[1])
		if !ok {
			it = &item{kind: typeHash, hash: make(map[string]string)}
			s.data[args[1]] = it
		} else if it.kind != typeHash {
			return errWrongType()
		}
		var added int64
		for i := 2; i < len(args); i += 2 {
			if _, exists := it.hash[args[i]]; !exists {
				added++
			}
			it.hash[args[i]] = args[i+1]
		}
		return resp.Value{Kind: resp.IntegerKind, Int: added}
	case "HGET":
		if len(args) != 3 {
			return errWrongArgs(cmd)
		}
		it, ok := s.getValidLocked(args[1])
		if !ok {
			return resp.Value{Kind: resp.BulkString, Null: true}
		}
		if it.kind != typeHash {
			return errWrongType()
		}
		val, exists := it.hash[args[2]]
		if !exists {
			return resp.Value{Kind: resp.BulkString, Null: true}
		}
		return resp.Value{Kind: resp.BulkString, Str: val}
	case "HDEL":
		if len(args) < 3 {
			return errWrongArgs(cmd)
		}
		it, ok := s.getValidLocked(args[1])
		if !ok {
			return resp.Value{Kind: resp.IntegerKind, Int: 0}
		}
		if it.kind != typeHash {
			return errWrongType()
		}
		var removed int64
		for _, f := range args[2:] {
			if _, exists := it.hash[f]; exists {
				delete(it.hash, f)
				removed++
			}
		}
		if len(it.hash) == 0 {
			delete(s.data, args[1])
		}
		return resp.Value{Kind: resp.IntegerKind, Int: removed}
	case "HGETALL":
		if len(args) != 2 {
			return errWrongArgs(cmd)
		}
		it, ok := s.getValidLocked(args[1])
		if !ok {
			return resp.Value{Kind: resp.ArrayKind, Array: []resp.Value{}}
		}
		if it.kind != typeHash {
			return errWrongType()
		}
		keys := make([]string, 0, len(it.hash))
		for k := range it.hash {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		arr := make([]resp.Value, 0, len(keys)*2)
		for _, k := range keys {
			arr = append(arr, resp.Value{Kind: resp.BulkString, Str: k}, resp.Value{Kind: resp.BulkString, Str: it.hash[k]})
		}
		return resp.Value{Kind: resp.ArrayKind, Array: arr}
	case "SADD":
		if len(args) < 3 {
			return errWrongArgs(cmd)
		}
		it, ok := s.getValidLocked(args[1])
		if !ok {
			it = &item{kind: typeSet, set: make(map[string]struct{})}
			s.data[args[1]] = it
		} else if it.kind != typeSet {
			return errWrongType()
		}
		var added int64
		for _, m := range args[2:] {
			if _, exists := it.set[m]; !exists {
				it.set[m] = struct{}{}
				added++
			}
		}
		return resp.Value{Kind: resp.IntegerKind, Int: added}
	case "SREM":
		if len(args) < 3 {
			return errWrongArgs(cmd)
		}
		it, ok := s.getValidLocked(args[1])
		if !ok {
			return resp.Value{Kind: resp.IntegerKind, Int: 0}
		}
		if it.kind != typeSet {
			return errWrongType()
		}
		var removed int64
		for _, m := range args[2:] {
			if _, exists := it.set[m]; exists {
				delete(it.set, m)
				removed++
			}
		}
		if len(it.set) == 0 {
			delete(s.data, args[1])
		}
		return resp.Value{Kind: resp.IntegerKind, Int: removed}
	case "SMEMBERS":
		if len(args) != 2 {
			return errWrongArgs(cmd)
		}
		it, ok := s.getValidLocked(args[1])
		if !ok {
			return resp.Value{Kind: resp.ArrayKind, Array: []resp.Value{}}
		}
		if it.kind != typeSet {
			return errWrongType()
		}
		members := make([]string, 0, len(it.set))
		for m := range it.set {
			members = append(members, m)
		}
		sort.Strings(members)
		arr := make([]resp.Value, len(members))
		for i, m := range members {
			arr[i] = resp.Value{Kind: resp.BulkString, Str: m}
		}
		return resp.Value{Kind: resp.ArrayKind, Array: arr}
	default:
		return resp.Value{Kind: resp.ErrorKind, Str: fmt.Sprintf("ERR unknown command %q", args[0])}
	}
}

func errWrongArgs(cmd string) resp.Value {
	return resp.Value{Kind: resp.ErrorKind, Str: fmt.Sprintf("ERR wrong number of arguments for %q command", cmd)}
}

func errWrongType() resp.Value {
	return resp.Value{Kind: resp.ErrorKind, Str: "WRONGTYPE Operation against a key holding the wrong kind of value"}
}
