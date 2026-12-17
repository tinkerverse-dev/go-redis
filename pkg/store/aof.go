package store

import (
	"bufio"
	"errors"
	"io"
	"os"
	"sync"

	"github.com/tinkerverse-dev/go-redis/pkg/resp"
)

// AOF appends mutating commands to disk using RESP v2 array framing.
type AOF struct {
	mu   sync.Mutex
	file *os.File
}

// OpenAOF opens or creates an AOF file at path.
func OpenAOF(path string) (*AOF, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &AOF{file: f}, nil
}

// Append writes a command slice cleanly to disk.
func (a *AOF) Append(args []string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, err := a.file.Write(resp.CommandArray(args...)); err != nil {
		return err
	}
	return a.file.Sync()
}

// Replay reads all recorded RESP commands from the beginning of the AOF file.
func (a *AOF) Replay(fn func(args []string)) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, err := a.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	r := bufio.NewReader(a.file)
	for {
		val, err := resp.ReadValue(r)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if val.Kind != resp.ArrayKind || len(val.Array) == 0 {
			continue
		}
		args := make([]string, len(val.Array))
		for i, item := range val.Array {
			args[i] = item.Str
		}
		fn(args)
	}
	_, err := a.file.Seek(0, io.SeekEnd)
	return err
}

// Close closes the underlying AOF file descriptor.
func (a *AOF) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.file.Close()
}
