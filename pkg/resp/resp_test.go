package resp

import (
	"bufio"
	"bytes"
	"io"
	"strings"
	"testing"
)

func TestEncodeAndDecodeRoundTripAllTypes(t *testing.T) {
	cases := []struct {
		name string
		val  Value
		wire string
	}{
		{"simple string", Value{Kind: SimpleString, Str: "OK"}, "+OK\r\n"},
		{"error", Value{Kind: ErrorKind, Str: "ERR boom"}, "-ERR boom\r\n"},
		{"positive int", Value{Kind: IntegerKind, Int: 42}, ":42\r\n"},
		{"negative int", Value{Kind: IntegerKind, Int: -7}, ":-7\r\n"},
		{"bulk string", Value{Kind: BulkString, Str: "hello\r\nworld"}, "$12\r\nhello\r\nworld\r\n"},
		{"empty bulk", Value{Kind: BulkString, Str: ""}, "$0\r\n\r\n"},
		{"null bulk", Value{Kind: BulkString, Null: true}, "$-1\r\n"},
		{"null array", Value{Kind: ArrayKind, Null: true}, "*-1\r\n"},
		{"empty array", Value{Kind: ArrayKind, Array: []Value{}}, "*0\r\n"},
		{
			"nested array",
			Value{
				Kind: ArrayKind,
				Array: []Value{
					{Kind: BulkString, Str: "SET"},
					{Kind: ArrayKind, Array: []Value{{Kind: IntegerKind, Int: 1}, {Kind: SimpleString, Str: "PONG"}}},
				},
			},
			"*2\r\n$3\r\nSET\r\n*2\r\n:1\r\n+PONG\r\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			encoded := Encode(tc.val)
			if string(encoded) != tc.wire {
				t.Fatalf("Encode mismatch: got %q want %q", string(encoded), tc.wire)
			}
			got, err := ReadValue(bufio.NewReader(bytes.NewReader(encoded)))
			if err != nil {
				t.Fatalf("ReadValue failed: %v", err)
			}
			if string(Encode(got)) != tc.wire {
				t.Fatalf("round-trip mismatch: got %q want %q", string(Encode(got)), tc.wire)
			}
		})
	}
}

func TestReadValueInlineCommandAndEOF(t *testing.T) {
	v, err := ReadValue(bufio.NewReader(strings.NewReader("PING hello\r\n")))
	if err != nil {
		t.Fatalf("inline ReadValue: %v", err)
	}
	if v.Kind != ArrayKind || len(v.Array) != 2 || v.Array[0].Str != "PING" || v.Array[1].Str != "hello" {
		t.Fatalf("unexpected inline parse: %+v", v)
	}

	_, err = ReadValue(bufio.NewReader(strings.NewReader("")))
	if err != io.EOF {
		t.Fatalf("expected io.EOF on empty stream, got %v", err)
	}
}

func TestReadValueRejectsMalformedInput(t *testing.T) {
	badInputs := []struct {
		name string
		wire string
	}{
		{"missing CRLF on simple string", "+OK\n"},
		{"non-numeric integer", ":abc\r\n"},
		{"non-numeric bulk length", "$xyz\r\n"},
		{"invalid negative bulk length", "$-2\r\n"},
		{"oversized bulk length", "$999999999\r\n"},
		{"truncated bulk payload", "$5\r\nhi\r\n"},
		{"missing CRLF after bulk payload", "$3\r\nabcXX"},
		{"non-numeric array length", "*NaN\r\n"},
		{"invalid negative array length", "*-5\r\n"},
		{"oversized array length", "*999999999\r\n"},
		{"truncated array elements", "*2\r\n$3\r\nGET\r\n"},
		{"excessive array nesting", strings.Repeat("*1\r\n", 80) + "+OK\r\n"},
	}

	for _, tc := range badInputs {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ReadValue(bufio.NewReader(strings.NewReader(tc.wire))); err == nil {
				t.Fatalf("expected error for %s (%q)", tc.name, tc.wire)
			}
		})
	}
}
