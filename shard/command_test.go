package shard

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/gopal089/quorum/kv"
)

func join(client, seq uint64, ids ...GroupID) Command {
	return Command{Op: OpJoin, Groups: groups(ids...), ClientID: client, Seq: seq}
}

func leave(client, seq uint64, id GroupID) Command {
	return Command{Op: OpLeave, Group: id, ClientID: client, Seq: seq}
}

func query(num uint64) Command { return Command{Op: OpQuery, Num: num} }

func TestCommandRoundTrip(t *testing.T) {
	for _, cmd := range []Command{
		join(1, 1, 1),
		join(1, 2, 3, 200, 70000),
		{Op: OpJoin, Groups: map[GroupID][]string{1 << 60: {"only-one"}}, ClientID: 1<<64 - 1, Seq: 1<<64 - 1},
		leave(7, 300, 42),
		query(0),
		query(Latest),
		finish(3, 70),
		{Op: OpGroups},
		{Op: OpQuery, Num: 5, ClientID: 3, Seq: 9}, // allowed, though not needed
		{Op: OpFinish, Group: 1 << 60, Num: 5, ClientID: 3, Seq: 9},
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
	crowd := make(map[GroupID][]string)
	for id := GroupID(1); id <= MaxJoin+1; id++ {
		crowd[id] = servers(id)
	}
	one := func(servers ...string) map[GroupID][]string { return map[GroupID][]string{1: servers} }
	for name, cmd := range map[string]Command{
		"no op":                 {},
		"unknown op":            {Op: 9, ClientID: 1, Seq: 1},
		"join nobody":           {Op: OpJoin, ClientID: 1, Seq: 1},
		"join too many groups":  {Op: OpJoin, Groups: crowd, ClientID: 1, Seq: 1},
		"join group 0":          {Op: OpJoin, Groups: groups(0), ClientID: 1, Seq: 1},
		"join 0 and 1":          {Op: OpJoin, Groups: groups(0, 1), ClientID: 1, Seq: 1},
		"join, server in two":   {Op: OpJoin, Groups: map[GroupID][]string{1: {"a", "b"}, 2: {"c", "b"}}, ClientID: 1, Seq: 1},
		"join and leave":        {Op: OpJoin, Groups: groups(1), Group: 2, ClientID: 1, Seq: 1},
		"join without servers":  {Op: OpJoin, Groups: one(), ClientID: 1, Seq: 1},
		"join, empty server":    {Op: OpJoin, Groups: one("a", ""), ClientID: 1, Seq: 1},
		"join, long server":     {Op: OpJoin, Groups: one(long), ClientID: 1, Seq: 1},
		"join, same twice":      {Op: OpJoin, Groups: one("a", "b", "a"), ClientID: 1, Seq: 1},
		"join, too many":        {Op: OpJoin, Groups: one(many...), ClientID: 1, Seq: 1},
		"join with a number":    {Op: OpJoin, Groups: groups(1), Num: 3, ClientID: 1, Seq: 1},
		"join without client":   {Op: OpJoin, Groups: groups(1), Seq: 1},
		"join without sequence": {Op: OpJoin, Groups: groups(1), ClientID: 1},
		"leave group 0":         {Op: OpLeave, ClientID: 1, Seq: 1},
		"leave with groups":     {Op: OpLeave, Group: 1, Groups: groups(1), ClientID: 1, Seq: 1},
		"leave without client":  {Op: OpLeave, Group: 1},
		"finish without group":  {Op: OpFinish, Num: 1},
		"finish nothing":        {Op: OpFinish, Group: 1},
		"finish with groups":    {Op: OpFinish, Group: 1, Num: 1, Groups: groups(1)},
		"groups of a group":     {Op: OpGroups, Group: 1},
		"groups with a number":  {Op: OpGroups, Num: 1},
		"query with a group":    {Op: OpQuery, Group: 1},
		"query with groups":     {Op: OpQuery, Groups: groups(1)},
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
}

// TestOtherServicesCommandsAreRefused decodes commands of the key-value
// store: a node started on the wrong kind of log has to notice.
func TestOtherServicesCommandsAreRefused(t *testing.T) {
	for _, cmd := range []kv.Command{
		{Op: kv.OpPut, Key: "k", Value: []byte("v")},
		{Op: kv.OpPut, Key: "k", Value: []byte("v"), ClientID: 7, Seq: 1},
		{Op: kv.OpDelete, Key: "k", ClientID: 7, Seq: 1},
	} {
		data, err := cmd.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		if err := new(Command).UnmarshalBinary(data); !errors.Is(err, ErrInvalidCommand) || !strings.Contains(err.Error(), "not a command of the shard controller") {
			t.Errorf("a %v command of the key-value store: %v", cmd.Op, err)
		}
	}
	data, err := join(1, 1, 1).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if err := new(kv.Command).UnmarshalBinary(data); !errors.Is(err, kv.ErrInvalidCommand) {
		t.Errorf("the key-value store read a JOIN: %v", err)
	}
}

func TestCommandString(t *testing.T) {
	for want, cmd := range map[string]Command{
		"join(g3)": join(1, 1, 3), "join(g2, g3, g10)": join(1, 1, 10, 2, 3), "leave(g3)": leave(1, 1, 3), "query(7)": query(7), "query(latest)": query(Latest),
		"finish(g3, 7)": finish(3, 7), "groups()": {Op: OpGroups}, "op(9)(g0)": {Op: 9},
	} {
		if got := cmd.String(); got != want {
			t.Errorf("String() = %q, want %q", got, want)
		}
	}
	if OpJoin.String() != "JOIN" || OpLeave.String() != "LEAVE" || OpQuery.String() != "QUERY" || OpFinish.String() != "FINISH" || OpGroups.String() != "GROUPS" {
		t.Error("wrong operation names")
	}
}

func FuzzCommand(f *testing.F) {
	for _, cmd := range []Command{join(1, 1, 1), join(3, 1, 2, 300), leave(2, 9, 300), query(4), query(Latest), finish(2, 5), {Op: OpGroups}} {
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
