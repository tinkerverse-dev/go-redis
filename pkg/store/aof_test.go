package store

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestAOFAppendReplayAndCorruptDetection(t *testing.T) {
	aofPath := filepath.Join(t.TempDir(), "data.aof")
	aof, err := OpenAOF(aofPath)
	if err != nil {
		t.Fatalf("OpenAOF: %v", err)
	}

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				if err := aof.Append([]string{"INCR", "hits"}); err != nil {
					t.Errorf("Append: %v", err)
				}
			}
		}()
	}
	wg.Wait()
	if err := aof.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	aof2, err := OpenAOF(aofPath)
	if err != nil {
		t.Fatalf("reopen AOF: %v", err)
	}
	s := New(nil)
	count := 0
	if err := aof2.Replay(func(args []string) {
		count++
		_ = s.Exec(args)
	}); err != nil {
		t.Fatalf("Replay: %v", err)
	}
	_ = aof2.Close()

	if count != 40 || s.Exec([]string{"GET", "hits"}).Str != "40" {
		t.Fatalf("expected 40 replayed increments, got count=%d hits=%q", count, s.Exec([]string{"GET", "hits"}).Str)
	}

	// Corrupt trailing frame must return replay error
	corruptPath := filepath.Join(t.TempDir(), "corrupt.aof")
	if err := os.WriteFile(corruptPath, []byte("*2\r\n$3\r\nSET\r\n$10\r\ntrunc"), 0o644); err != nil {
		t.Fatalf("write corrupt AOF: %v", err)
	}
	badAOF, err := OpenAOF(corruptPath)
	if err != nil {
		t.Fatalf("OpenAOF corrupt: %v", err)
	}
	defer badAOF.Close()
	if err := badAOF.Replay(func(args []string) {}); err == nil {
		t.Fatal("expected Replay error on truncated AOF frame")
	}
}
