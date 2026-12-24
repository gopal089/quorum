package group

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/shard"
)

func TestCommandRoundTrip(t *testing.T) {
	h := history(t, []shard.GroupID{1, 2})
	for _, cmd := range []Command{
		put("k", "v"),
		appendTo("k", "v", 1<<63, 12),
		get("k"),
		adopt(2, h[1]),
		adopt(1<<40, h[1]), // a group that is not in the configuration owns nothing, but may adopt it
	} {
		data, err := cmd.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		var got Command
		if err := got.UnmarshalBinary(data); err != nil || !reflect.DeepEqual(got, cmd) {
			t.Fatalf("round trip of %+v: %+v, %v", cmd, got, err)
		}
		for n := range data {
			if err := new(Command).UnmarshalBinary(data[:n]); err == nil {
				t.Fatalf("%+v cut to %d of %d bytes was accepted", cmd, n, len(data))
			}
		}
		if err := new(Command).UnmarshalBinary(append(data, 0)); err == nil {
			t.Fatalf("%+v with an extra byte was accepted", cmd)
		}
	}
	if !get("k").ReadOnly() || put("k", "v").ReadOnly() || adopt(1, h[1]).ReadOnly() {
		t.Error("only GETs are reads")
	}
}

func TestInvalidCommands(t *testing.T) {
	h := history(t, []shard.GroupID{1, 2}, []shard.GroupID{3})
	noOwner := h[1].Clone()
	noOwner.Shards[7] = 0
	for name, tc := range map[string]struct {
		cmd  Command
		want string
	}{
		"nothing":             {Command{}, "unknown op"},
		"empty key":           {put("", "v"), "empty key"},
		"no group":            {adopt(shard.NoGroup, h[1]), "needs the ID"},
		"configuration 0":     {adopt(1, h[0]), "only use configuration 1, not 0"},
		"later configuration": {adopt(1, h[2]), "only use configuration 1, not 2"},
		"without groups":      {adopt(1, shard.Config{Num: 1}), "has no groups"},
		"without an owner":    {adopt(1, noOwner), "shard 7 is owned by group 0"},
	} {
		if _, err := tc.cmd.MarshalBinary(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: MarshalBinary = %v, want an error with %q", name, err, tc.want)
		}
		if _, err := NewState().Apply(tc.cmd); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Apply = %v, want an error with %q", name, err, tc.want)
		}
	}
}

// TestOtherServicesCommandsAreRefused decodes commands of the unsharded
// key-value store and of the shard controller, and the other way round: a
// node started on the wrong kind of log has to notice.
func TestOtherServicesCommandsAreRefused(t *testing.T) {
	plain := kv.Command{Op: kv.OpPut, Key: "k", Value: []byte("v"), ClientID: 3, Seq: 1}
	leave := shard.Command{Op: shard.OpLeave, Group: 1, ClientID: 3, Seq: 1}
	fromStore, err1 := plain.MarshalBinary()
	fromController, err2 := leave.MarshalBinary()
	fromGroup, err3 := Command{KV: plain}.MarshalBinary()
	if err := errors.Join(err1, err2, err3); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{"key-value store": fromStore, "shard controller": fromController} {
		if err := new(Command).UnmarshalBinary(data); err == nil || !strings.Contains(err.Error(), "not a command of a data group") {
			t.Errorf("a command of the %s: %v", name, err)
		}
	}
	if err := new(kv.Command).UnmarshalBinary(fromGroup); err == nil {
		t.Error("the key-value store read a data group's command")
	}
	if err := new(shard.Command).UnmarshalBinary(fromGroup); err == nil {
		t.Error("the shard controller read a data group's command")
	}
}

func FuzzCommand(f *testing.F) {
	h := history(f, []shard.GroupID{1, 2})
	for _, cmd := range []Command{put("k", "v"), appendTo("k", "v", 3, 9), get("k"), adopt(2, h[1])} {
		data, err := cmd.MarshalBinary()
		if err != nil {
			f.Fatal(err)
		}
		f.Add(data)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var cmd, back Command
		if err := cmd.UnmarshalBinary(data); err != nil {
			return
		}
		again, err := cmd.MarshalBinary()
		if err != nil {
			t.Fatalf("decoded %+v, which cannot be encoded: %v", cmd, err)
		}
		if err := back.UnmarshalBinary(again); err != nil || !reflect.DeepEqual(back, cmd) {
			t.Fatalf("round trip of %+v gave %+v, %v", cmd, back, err)
		}
	})
}
