package shard

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

func join(client, seq uint64, id GroupID) Command {
	return Command{Op: OpJoin, Group: id, Servers: servers(id), ClientID: client, Seq: seq}
}

func leave(client, seq uint64, id GroupID) Command {
	return Command{Op: OpLeave, Group: id, ClientID: client, Seq: seq}
}

func query(num uint64) Command { return Command{Op: OpQuery, Num: num} }

func TestCommandRoundTrip(t *testing.T) {
	for _, cmd := range []Command{
		join(1, 1, 1),
		{Op: OpJoin, Group: 1 << 60, Servers: []string{"only-one"}, ClientID: 1<<64 - 1, Seq: 1<<64 - 1},
		leave(7, 300, 42),
		query(0),
		query(Latest),
		{Op: OpQuery, Num: 5, ClientID: 3, Seq: 9}, // allowed, though not needed
	} {
		data, err := cmd.MarshalBinary()
		if err != nil {
			t.Fatalf("%+v: %v", cmd, err)
		}
		var got Command
		if err := got.UnmarshalBinary(data); err != nil {
			t.Fatalf("%+v: decode: %v", cmd, err)
		}
		if !reflect.DeepEqual(got, cmd) {
			t.Errorf("round trip:\n got  %+v\n want %+v", got, cmd)
		}
		for n := range data {
			if err := new(Command).UnmarshalBinary(data[:n]); !errors.Is(err, ErrInvalidCommand) {
				t.Errorf("%v cut to %d of %d bytes: %v, want ErrInvalidCommand", cmd, n, len(data), err)
			}
		}
		if err := new(Command).UnmarshalBinary(append(data, 0)); !errors.Is(err, ErrInvalidCommand) {
			t.Errorf("%v with an extra byte: %v, want ErrInvalidCommand", cmd, err)
		}
	}
}

func TestInvalidCommands(t *testing.T) {
	long := strings.Repeat("x", MaxServerBytes+1)
	many := make([]string, MaxServers+1)
	for i := range many {
		many[i] = strings.Repeat("s", i+1)
	}
	for name, cmd := range map[string]Command{
		"no op":                 {},
		"unknown op":            {Op: 9, ClientID: 1, Seq: 1},
		"join group 0":          {Op: OpJoin, Servers: servers(1), ClientID: 1, Seq: 1},
		"join without servers":  {Op: OpJoin, Group: 1, ClientID: 1, Seq: 1},
		"join, empty server":    {Op: OpJoin, Group: 1, Servers: []string{"a", ""}, ClientID: 1, Seq: 1},
		"join, long server":     {Op: OpJoin, Group: 1, Servers: []string{long}, ClientID: 1, Seq: 1},
		"join, same twice":      {Op: OpJoin, Group: 1, Servers: []string{"a", "b", "a"}, ClientID: 1, Seq: 1},
		"join, too many":        {Op: OpJoin, Group: 1, Servers: many, ClientID: 1, Seq: 1},
		"join with a number":    {Op: OpJoin, Group: 1, Servers: servers(1), Num: 3, ClientID: 1, Seq: 1},
		"join without client":   {Op: OpJoin, Group: 1, Servers: servers(1), Seq: 1},
		"join without sequence": {Op: OpJoin, Group: 1, Servers: servers(1), ClientID: 1},
		"leave group 0":         {Op: OpLeave, ClientID: 1, Seq: 1},
		"leave with servers":    {Op: OpLeave, Group: 1, Servers: servers(1), ClientID: 1, Seq: 1},
		"leave without client":  {Op: OpLeave, Group: 1},
		"query with a group":    {Op: OpQuery, Group: 1},
		"query with servers":    {Op: OpQuery, Servers: servers(1)},
	} {
		if err := cmd.Validate(); !errors.Is(err, ErrInvalidCommand) {
			t.Errorf("%s: Validate = %v, want ErrInvalidCommand", name, err)
		}
		if _, err := cmd.MarshalBinary(); !errors.Is(err, ErrInvalidCommand) {
			t.Errorf("%s: MarshalBinary = %v, want ErrInvalidCommand", name, err)
		}
		if _, err := NewController().Apply(cmd); !errors.Is(err, ErrInvalidCommand) {
			t.Errorf("%s: Apply = %v, want ErrInvalidCommand", name, err)
		}
	}
	if err := new(Command).UnmarshalBinary([]byte{2, 3, 0, 0, 0}); err == nil || !strings.Contains(err.Error(), "version 2") {
		t.Errorf("a command of version 2: %v", err)
	}
}

func TestCommandString(t *testing.T) {
	for want, cmd := range map[string]Command{
		"join(g3)": join(1, 1, 3), "leave(g3)": leave(1, 1, 3), "query(7)": query(7), "query(latest)": query(Latest),
		"op(9)(g0)": {Op: 9},
	} {
		if got := cmd.String(); got != want {
			t.Errorf("String() = %q, want %q", got, want)
		}
	}
	if OpJoin.String() != "JOIN" || OpLeave.String() != "LEAVE" || OpQuery.String() != "QUERY" {
		t.Error("wrong operation names")
	}
}

func FuzzCommand(f *testing.F) {
	for _, cmd := range []Command{join(1, 1, 1), leave(2, 9, 300), query(4), query(Latest)} {
		data, err := cmd.MarshalBinary()
		if err != nil {
			f.Fatal(err)
		}
		f.Add(data)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var cmd Command
		if err := cmd.UnmarshalBinary(data); err != nil {
			if !errors.Is(err, ErrInvalidCommand) {
				t.Fatalf("decode error %v does not wrap ErrInvalidCommand", err)
			}
			return
		}
		again, err := cmd.MarshalBinary()
		if err != nil {
			t.Fatalf("decoded %+v, which cannot be encoded: %v", cmd, err)
		}
		var back Command
		if err := back.UnmarshalBinary(again); err != nil || !reflect.DeepEqual(back, cmd) {
			t.Fatalf("round trip of %+v gave %+v, %v", cmd, back, err)
		}
	})
}
