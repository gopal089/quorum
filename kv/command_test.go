package kv

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

func TestCommandRoundTrip(t *testing.T) {
	tests := []Command{
		{Op: OpPut, Key: "color", Value: []byte("blue")},
		{Op: OpPut, Key: "empty", Value: nil},
		{Op: OpPut, Key: "binary", Value: []byte{0x00, 0xff, 0x00, '\n'}},
		{Op: OpPut, Key: "users/42/name", Value: []byte("ünïcödé ✓")},
		{Op: OpPut, Key: strings.Repeat("k", MaxKeySize), Value: bytes.Repeat([]byte("v"), MaxValueSize)},
		{Op: OpGet, Key: "color"},
		{Op: OpDelete, Key: "color"},
		{Op: OpAppend, Key: "log", Value: []byte("line\n")},
		{Op: OpPut, Key: "color", Value: []byte("blue"), ClientID: 1<<64 - 1, Seq: 1},
		{Op: OpAppend, Key: "log", Value: []byte("x"), ClientID: 42, Seq: 300},
		{Op: OpGet, Key: "color", ClientID: 7, Seq: 9},
	}
	for _, want := range tests {
		t.Run(want.Op.String()+"/"+want.Key[:min(len(want.Key), 16)], func(t *testing.T) {
			data, err := want.MarshalBinary()
			if err != nil {
				t.Fatalf("MarshalBinary: %v", err)
			}
			var got Command
			if err := got.UnmarshalBinary(data); err != nil {
				t.Fatalf("UnmarshalBinary: %v", err)
			}
			if got.Op != want.Op || got.Key != want.Key || !bytes.Equal(got.Value, want.Value) ||
				got.ClientID != want.ClientID || got.Seq != want.Seq {
				t.Fatalf("round trip = %+v, want %+v", got, want)
			}
		})
	}
}

// TestCommandEncodingIsStable pins the byte layout. Commands live in logs on
// disk, so changing the layout without a new version byte would make old
// logs unreadable.
func TestCommandEncodingIsStable(t *testing.T) {
	tests := []struct {
		cmd  Command
		want []byte
	}{
		{
			cmd:  Command{Op: OpPut, Key: "color", Value: []byte("blue")},
			want: []byte{1, 1, 5, 'c', 'o', 'l', 'o', 'r', 4, 'b', 'l', 'u', 'e'},
		},
		{
			cmd:  Command{Op: OpGet, Key: "color"},
			want: []byte{1, 2, 5, 'c', 'o', 'l', 'o', 'r', 0},
		},
		{
			cmd:  Command{Op: OpDelete, Key: "color"},
			want: []byte{1, 3, 5, 'c', 'o', 'l', 'o', 'r', 0},
		},
		{
			// Version 2: client ID 300 (uvarint ac 02) and sequence number 7.
			cmd:  Command{Op: OpAppend, Key: "log", Value: []byte("x"), ClientID: 300, Seq: 7},
			want: []byte{2, 4, 0xac, 0x02, 7, 3, 'l', 'o', 'g', 1, 'x'},
		},
	}
	for _, tc := range tests {
		got, err := tc.cmd.MarshalBinary()
		if err != nil {
			t.Fatalf("%v: MarshalBinary: %v", tc.cmd.Op, err)
		}
		if !bytes.Equal(got, tc.want) {
			t.Errorf("%v: encoded = % x, want % x", tc.cmd.Op, got, tc.want)
		}
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name string
		cmd  Command
		ok   bool
	}{
		{"put", Command{Op: OpPut, Key: "k", Value: []byte("v")}, true},
		{"put empty value", Command{Op: OpPut, Key: "k"}, true},
		{"max sizes", Command{Op: OpPut, Key: strings.Repeat("k", MaxKeySize), Value: make([]byte, MaxValueSize)}, true},
		{"zero op", Command{Key: "k"}, false},
		{"unknown op", Command{Op: 9, Key: "k"}, false},
		{"empty key", Command{Op: OpPut, Value: []byte("v")}, false},
		{"key too long", Command{Op: OpPut, Key: strings.Repeat("k", MaxKeySize+1)}, false},
		{"value too long", Command{Op: OpPut, Key: "k", Value: make([]byte, MaxValueSize+1)}, false},
		{"get with value", Command{Op: OpGet, Key: "k", Value: []byte("v")}, false},
		{"delete with value", Command{Op: OpDelete, Key: "k", Value: []byte("v")}, false},
		{"append", Command{Op: OpAppend, Key: "k", Value: []byte("v")}, true},
		{"with client", Command{Op: OpPut, Key: "k", ClientID: 9, Seq: 1}, true},
		{"client without sequence", Command{Op: OpPut, Key: "k", ClientID: 9}, false},
		{"sequence without client", Command{Op: OpPut, Key: "k", Seq: 1}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cmd.Validate()
			if tc.ok && err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
			if !tc.ok && !errors.Is(err, ErrInvalidCommand) {
				t.Fatalf("Validate() = %v, want ErrInvalidCommand", err)
			}
			if _, merr := tc.cmd.MarshalBinary(); (merr == nil) != tc.ok {
				t.Fatalf("MarshalBinary error = %v, want error: %v", merr, !tc.ok)
			}
		})
	}
}

func TestUnmarshalRejectsMalformedInput(t *testing.T) {
	tests := []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"one byte", []byte{1}},
		{"unknown version", []byte{3, 1, 1, 'k', 1, 'v'}},
		{"version 2 with client ID 0", []byte{2, 1, 0, 1, 1, 'k', 0}},
		{"version 2 with sequence 0", []byte{2, 1, 5, 0, 1, 'k', 0}},
		{"version 2 missing sequence", []byte{2, 1, 5}},
		{"unknown op", []byte{1, 7, 1, 'k', 0}},
		{"missing key length", []byte{1, 1}},
		{"key length runs off the end", []byte{1, 1, 5, 'k'}},
		{"key length over limit", []byte{1, 1, 0xff, 0xff, 0xff, 0xff, 0x0f}},
		{"empty key", []byte{1, 1, 0, 1, 'v'}},
		{"missing value length", []byte{1, 1, 1, 'k'}},
		{"value runs off the end", []byte{1, 1, 1, 'k', 3, 'v'}},
		{"value length over limit", []byte{1, 1, 1, 'k', 0xff, 0xff, 0xff, 0xff, 0x0f}},
		{"get with a value", []byte{1, 2, 1, 'k', 1, 'v'}},
		{"trailing bytes", []byte{1, 3, 1, 'k', 0, 'x'}},
		{"overlong varint", []byte{1, 1, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cmd := Command{Op: OpPut, Key: "untouched"}
			err := cmd.UnmarshalBinary(tc.data)
			if !errors.Is(err, ErrInvalidCommand) {
				t.Fatalf("UnmarshalBinary(% x) = %v, want ErrInvalidCommand", tc.data, err)
			}
			if cmd.Key != "untouched" {
				t.Fatalf("failed UnmarshalBinary modified the command: %+v", cmd)
			}
		})
	}
}

func TestUnmarshalCopiesValue(t *testing.T) {
	data, err := Command{Op: OpPut, Key: "k", Value: []byte("original")}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var cmd Command
	if err := cmd.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	for i := range data {
		data[i] = 'X' // the log may reuse its buffer
	}
	if string(cmd.Value) != "original" || cmd.Key != "k" {
		t.Fatalf("decoded command changed with its input buffer: %q=%q", cmd.Key, cmd.Value)
	}
}

func TestOpString(t *testing.T) {
	for op, want := range map[Op]string{OpPut: "PUT", OpGet: "GET", OpDelete: "DELETE", OpAppend: "APPEND", 42: "Op(42)"} {
		if got := op.String(); got != want {
			t.Errorf("Op(%d).String() = %q, want %q", uint8(op), got, want)
		}
	}
}

// FuzzUnmarshalBinary checks that no input can crash the decoder, and that
// anything it accepts survives a re-encode/decode round trip unchanged.
func FuzzUnmarshalBinary(f *testing.F) {
	for _, c := range []Command{
		{Op: OpPut, Key: "color", Value: []byte("blue")},
		{Op: OpGet, Key: "color"},
		{Op: OpDelete, Key: "color"},
		{Op: OpAppend, Key: "log", Value: []byte("x"), ClientID: 300, Seq: 7},
	} {
		data, err := c.MarshalBinary()
		if err != nil {
			f.Fatal(err)
		}
		f.Add(data)
	}
	f.Add([]byte{1, 1, 0xff, 0xff, 0xff, 0xff, 0x0f})

	f.Fuzz(func(t *testing.T, data []byte) {
		var cmd Command
		if err := cmd.UnmarshalBinary(data); err != nil {
			if !errors.Is(err, ErrInvalidCommand) {
				t.Fatalf("error %v does not wrap ErrInvalidCommand", err)
			}
			return
		}
		again, err := cmd.MarshalBinary()
		if err != nil {
			t.Fatalf("decoded command does not re-encode: %v", err)
		}
		var back Command
		if err := back.UnmarshalBinary(again); err != nil {
			t.Fatalf("re-encoded command does not decode: %v", err)
		}
		if back.Op != cmd.Op || back.Key != cmd.Key || !bytes.Equal(back.Value, cmd.Value) ||
			back.ClientID != cmd.ClientID || back.Seq != cmd.Seq {
			t.Fatalf("round trip changed the command: %+v -> %+v", cmd, back)
		}
	})
}
