package main

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestCLIBadFlagsAndStartupShutdown(t *testing.T) {
	var out, errBuf bytes.Buffer
	if code := run([]string{"--no-such-flag"}, &out, &errBuf, nil); code != 2 {
		t.Fatalf("expected exit 2 on bad flag, got %d", code)
	}

	errBuf.Reset()
	if code := run([]string{"--aof", "/nonexistent-dir-xyz/a.aof"}, &out, &errBuf, nil); code != 1 {
		t.Fatalf("expected exit 1 on bad AOF path, got %d", code)
	}

	stopCh := make(chan struct{})
	done := make(chan int, 1)
	go func() {
		done <- run([]string{"--addr", "127.0.0.1:0"}, &out, &errBuf, stopCh)
	}()
	time.Sleep(50 * time.Millisecond)
	close(stopCh)
	if code := <-done; code != 0 {
		t.Fatalf("expected clean shutdown exit 0, got %d (stderr=%s)", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "go-redis listening") {
		t.Fatalf("unexpected stdout: %q", out.String())
	}
}
