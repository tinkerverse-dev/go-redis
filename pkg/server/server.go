package server

import (
	"bufio"
	"errors"
	"io"
	"net"
	"strings"
	"sync"

	"github.com/tinkerverse-dev/go-redis/pkg/resp"
	"github.com/tinkerverse-dev/go-redis/pkg/store"
)

// Server handles concurrent TCP clients speaking RESP v2, transactions, and optional AOF persistence.
type Server struct {
	Store    *store.Store
	AOF      *store.AOF
	listener net.Listener
	wg       sync.WaitGroup
	mu       sync.Mutex
	conns    map[net.Conn]struct{}
	execMu   sync.RWMutex
	closed   bool
}

// New creates a Server wired to s and an optional AOF file (replaying it if present).
func New(s *store.Store, aof *store.AOF) (*Server, error) {
	srv := &Server{
		Store: s,
		AOF:   aof,
		conns: make(map[net.Conn]struct{}),
	}
	if aof != nil {
		if err := aof.Replay(func(args []string) { _ = s.Exec(args) }); err != nil {
			return nil, err
		}
	}
	return srv, nil
}

// ListenAndServe binds addr and serves incoming RESP clients until Close is called.
func (s *Server) ListenAndServe(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = ln.Close()
		return nil
	}
	s.listener = ln
	s.mu.Unlock()

	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed {
				return nil
			}
			return err
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return nil
		}
		s.conns[conn] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()

		go func(c net.Conn) {
			defer s.wg.Done()
			defer func() {
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
				_ = c.Close()
			}()
			s.handleConn(c)
		}(conn)
	}
}

// Addr returns the bound listener address once ListenAndServe has opened the socket.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// Close stops accepting new connections, closes active client sockets, and waits for handlers to finish.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.wg.Wait()
		return nil
	}
	s.closed = true
	ln := s.listener
	active := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		active = append(active, c)
	}
	s.mu.Unlock()

	var err error
	if ln != nil {
		err = ln.Close()
	}
	for _, c := range active {
		_ = c.Close()
	}
	s.wg.Wait()
	if s.AOF != nil {
		if cerr := s.AOF.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}
	return err
}

func (s *Server) executeOne(args []string) resp.Value {
	reply := s.Store.Exec(args)
	if s.AOF != nil && len(args) > 0 && store.IsMutating(args[0]) && reply.Kind != resp.ErrorKind && !reply.Null {
		_ = s.AOF.Append(args)
	}
	return reply
}

func (s *Server) handleConn(conn net.Conn) {
	r := bufio.NewReader(conn)
	var inTx bool
	var txQueue [][]string

	for {
		val, err := resp.ReadValue(r)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				_, _ = conn.Write(resp.Encode(resp.Value{Kind: resp.ErrorKind, Str: "ERR " + err.Error()}))
			}
			return
		}
		if val.Kind != resp.ArrayKind || len(val.Array) == 0 {
			_, _ = conn.Write(resp.Encode(resp.Value{Kind: resp.ErrorKind, Str: "ERR expected command array"}))
			continue
		}
		args := make([]string, len(val.Array))
		validArgs := true
		for i, a := range val.Array {
			if (a.Kind != resp.BulkString && a.Kind != resp.SimpleString) || a.Null {
				validArgs = false
				break
			}
			args[i] = a.Str
		}
		if !validArgs {
			_, _ = conn.Write(resp.Encode(resp.Value{Kind: resp.ErrorKind, Str: "ERR protocol error: command arguments must be bulk strings"}))
			continue
		}
		cmd := strings.ToUpper(args[0])

		switch cmd {
		case "MULTI":
			if inTx {
				_, _ = conn.Write(resp.Encode(resp.Value{Kind: resp.ErrorKind, Str: "ERR MULTI calls can not be nested"}))
				continue
			}
			inTx = true
			txQueue = nil
			_, _ = conn.Write(resp.Encode(resp.Value{Kind: resp.SimpleString, Str: "OK"}))
		case "DISCARD":
			if !inTx {
				_, _ = conn.Write(resp.Encode(resp.Value{Kind: resp.ErrorKind, Str: "ERR DISCARD without MULTI"}))
				continue
			}
			inTx = false
			txQueue = nil
			_, _ = conn.Write(resp.Encode(resp.Value{Kind: resp.SimpleString, Str: "OK"}))
		case "EXEC":
			if !inTx {
				_, _ = conn.Write(resp.Encode(resp.Value{Kind: resp.ErrorKind, Str: "ERR EXEC without MULTI"}))
				continue
			}
			s.execMu.Lock()
			replies := make([]resp.Value, len(txQueue))
			for i, qargs := range txQueue {
				replies[i] = s.executeOne(qargs)
			}
			s.execMu.Unlock()
			inTx = false
			txQueue = nil
			_, _ = conn.Write(resp.Encode(resp.Value{Kind: resp.ArrayKind, Array: replies}))
		default:
			if inTx {
				txQueue = append(txQueue, args)
				_, _ = conn.Write(resp.Encode(resp.Value{Kind: resp.SimpleString, Str: "QUEUED"}))
				continue
			}
			s.execMu.RLock()
			reply := s.executeOne(args)
			s.execMu.RUnlock()
			_, _ = conn.Write(resp.Encode(reply))
		}
	}
}
