package resp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

const (
	maxBulkSize     = 64 * 1024 * 1024
	maxArrayLen     = 1024 * 1024
	maxNestingDepth = 64
)

// Kind identifies a RESP v2 wire value type.
type Kind byte

const (
	SimpleString Kind = '+'
	ErrorKind    Kind = '-'
	IntegerKind  Kind = ':'
	BulkString   Kind = '$'
	ArrayKind    Kind = '*'
)

// Value represents a typed RESP v2 element, including null bulk strings and arrays.
type Value struct {
	Kind  Kind
	Str   string
	Int   int64
	Null  bool
	Array []Value
}

// ReadValue reads one complete RESP v2 element from r.
func ReadValue(r *bufio.Reader) (Value, error) {
	return readValueDepth(r, 0)
}

func readValueDepth(r *bufio.Reader, depth int) (Value, error) {
	if depth > maxNestingDepth {
		return Value{}, fmt.Errorf("RESP array nesting exceeds maximum depth %d", maxNestingDepth)
	}
	prefix, err := r.ReadByte()
	if err != nil {
		return Value{}, err
	}
	switch Kind(prefix) {
	case SimpleString, ErrorKind:
		line, err := readCRLFLine(r)
		if err != nil {
			return Value{}, err
		}
		return Value{Kind: Kind(prefix), Str: line}, nil
	case IntegerKind:
		line, err := readCRLFLine(r)
		if err != nil {
			return Value{}, err
		}
		n, err := strconv.ParseInt(line, 10, 64)
		if err != nil {
			return Value{}, fmt.Errorf("invalid RESP integer %q: %w", line, err)
		}
		return Value{Kind: IntegerKind, Int: n}, nil
	case BulkString:
		line, err := readCRLFLine(r)
		if err != nil {
			return Value{}, err
		}
		n, err := strconv.Atoi(line)
		if err != nil {
			return Value{}, fmt.Errorf("invalid RESP bulk length %q: %w", line, err)
		}
		if n == -1 {
			return Value{Kind: BulkString, Null: true}, nil
		}
		if n < -1 {
			return Value{}, fmt.Errorf("invalid negative RESP bulk length %d", n)
		}
		if n > maxBulkSize {
			return Value{}, fmt.Errorf("RESP bulk length %d exceeds limit %d", n, maxBulkSize)
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return Value{}, err
		}
		if buf[n] != '\r' || buf[n+1] != '\n' {
			return Value{}, errors.New("missing CRLF after bulk string payload")
		}
		return Value{Kind: BulkString, Str: string(buf[:n])}, nil
	case ArrayKind:
		line, err := readCRLFLine(r)
		if err != nil {
			return Value{}, err
		}
		count, err := strconv.Atoi(line)
		if err != nil {
			return Value{}, fmt.Errorf("invalid RESP array length %q: %w", line, err)
		}
		if count == -1 {
			return Value{Kind: ArrayKind, Null: true}, nil
		}
		if count < -1 {
			return Value{}, fmt.Errorf("invalid negative RESP array length %d", count)
		}
		if count > maxArrayLen {
			return Value{}, fmt.Errorf("RESP array length %d exceeds limit %d", count, maxArrayLen)
		}
		items := make([]Value, count)
		for i := 0; i < count; i++ {
			item, err := readValueDepth(r, depth+1)
			if err != nil {
				return Value{}, err
			}
			items[i] = item
		}
		return Value{Kind: ArrayKind, Array: items}, nil
	default:
		_ = r.UnreadByte()
		line, err := readInlineLine(r)
		if err != nil {
			return Value{}, err
		}
		fields := strings.Fields(line)
		items := make([]Value, len(fields))
		for i, f := range fields {
			items[i] = Value{Kind: BulkString, Str: f}
		}
		return Value{Kind: ArrayKind, Array: items}, nil
	}
}

func readCRLFLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	if !strings.HasSuffix(line, "\r\n") {
		return "", errors.New("protocol error: expected CRLF line ending")
	}
	return strings.TrimSuffix(line, "\r\n"), nil
}

func readInlineLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r"), nil
}

// Encode serializes v into RESP v2 wire bytes.
func Encode(v Value) []byte {
	var buf bytes.Buffer
	encodeInto(&buf, v)
	return buf.Bytes()
}

func encodeInto(buf *bytes.Buffer, v Value) {
	switch v.Kind {
	case SimpleString:
		fmt.Fprintf(buf, "+%s\r\n", v.Str)
	case ErrorKind:
		fmt.Fprintf(buf, "-%s\r\n", v.Str)
	case IntegerKind:
		fmt.Fprintf(buf, ":%d\r\n", v.Int)
	case BulkString:
		if v.Null {
			buf.WriteString("$-1\r\n")
			return
		}
		fmt.Fprintf(buf, "$%d\r\n%s\r\n", len(v.Str), v.Str)
	case ArrayKind:
		if v.Null {
			buf.WriteString("*-1\r\n")
			return
		}
		fmt.Fprintf(buf, "*%d\r\n", len(v.Array))
		for _, item := range v.Array {
			encodeInto(buf, item)
		}
	}
}

// CommandArray encodes command strings as a RESP array of bulk strings.
func CommandArray(parts ...string) []byte {
	items := make([]Value, len(parts))
	for i, p := range parts {
		items[i] = Value{Kind: BulkString, Str: p}
	}
	return Encode(Value{Kind: ArrayKind, Array: items})
}
