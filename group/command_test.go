package group

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/shard"
)

// somePiece is a valid piece.
func somePiece() Command {
	return Command{Piece: &Piece{MoveID: MoveID{Config: 300, Shard: 63}, From: 1, To: 1 << 40, Sum: 1<<64 - 1, Total: 5000, Offset: 4990, Data: []byte("0123456789")}}
}

func TestCommandRoundTrip(t *testing.T) {
	h := history(t, join(1, 2), join(3))
	question := Command{Piece: &Piece{MoveID: MoveID{Config: 2}, From: 1, To: 2}}
	for _, cmd := range []Command{
		put("k", "v"),
		appendTo("k", "v", 1<<63, 12),
		get("k"),
		adopt(2, h[1]),
		adopt(1<<40, h[1]), // a group that is not in the configuration owns nothing, but goes to it all the same
		adopt(3, h[2]),
		start(3, h[1]),
		stop(2, 0),
		drop(1<<40, 63),
		somePiece(),
		question,
	} {
		data, err := cmd.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		var got Command
		if err := got.UnmarshalBinary(data); err != nil || !reflect.DeepEqual(got, cmd) {
			t.Fatalf("round trip of %+v: %+v, %v", cmd, got, err)
		}
		// A piece's data is whatever is left at the end, so one that is cut
		// short, or has a byte more, looks like another piece.
		shortest := len(data)
		if cmd.Piece != nil {
			shortest -= len(cmd.Piece.Data)
		}
		for n := range shortest {
			if err := new(Command).UnmarshalBinary(data[:n]); err == nil {
				t.Fatalf("%+v cut to %d of %d bytes was accepted", cmd, n, len(data))
			}
		}
		if err := new(Command).UnmarshalBinary(append(data, 0)); err == nil {
			t.Fatalf("%+v with an extra byte was accepted", cmd)
		}
		readOnly := cmd.Piece == question.Piece || cmd.KV.Op == kv.OpGet
		if cmd.ReadOnly() != readOnly {
			t.Errorf("%+v: ReadOnly = %v, want %v", cmd, cmd.ReadOnly(), readOnly)
		}
	}
}

func TestInvalidCommands(t *testing.T) {
	h := history(t, join(1, 2), join(3))
	noOwner := h[1].Clone()
	noOwner.Shards[7] = 0
	piece := func(change func(*Piece)) Command {
		cmd := somePiece()
		change(cmd.Piece)
		return cmd
	}
	for name, tc := range map[string]struct {
		cmd  Command
		want string
	}{
		"nothing":            {Command{}, "unknown op"},
		"empty key":          {put("", "v"), "empty key"},
		"two things":         {Command{Stop: &MoveID{2, 1}, Drop: &MoveID{2, 1}}, "2 things at once"},
		"no group":           {adopt(shard.NoGroup, h[1]), "needs the ID"},
		"configuration 0":    {adopt(1, h[0]), "configuration 0 has no groups"},
		"without groups":     {adopt(1, shard.Config{Num: 1}), "has no groups"},
		"without an owner":   {adopt(1, noOwner), "shard 7 is owned by group 0"},
		"start with shards":  {start(3, h[2]), "group 3 cannot start without any data at configuration 2, because it owns 21 shards there"},
		"stop too early":     {stop(1, 0), "configuration 1 cannot move a shard"},
		"drop too early":     {drop(0, 0), "configuration 0 cannot move a shard"},
		"stop shard 64":      {stop(2, 64), "there is no shard 64"},
		"drop shard -1":      {drop(2, -1), "there is no shard -1"},
		"piece of shard 64":  {piece(func(p *Piece) { p.Shard = 64 }), "there is no shard 64"},
		"piece from nobody":  {piece(func(p *Piece) { p.From = 0 }), "from group 0"},
		"piece to nobody":    {piece(func(p *Piece) { p.To = 0 }), "to group 0"},
		"piece to itself":    {piece(func(p *Piece) { p.To = p.From }), "from group 1 to group 1"},
		"piece too large":    {piece(func(p *Piece) { p.Data, p.Total = make([]byte, MaxPieceSize+1), 1<<30 }), "too large"},
		"piece past the end": {piece(func(p *Piece) { p.Offset++ }), "does not fit in a shard of 5000"},
		"longer than all":    {piece(func(p *Piece) { p.Offset, p.Total = 0, 9 }), "does not fit in a shard of 9"},
		"far past the end":   {piece(func(p *Piece) { p.Offset = 1<<64 - 1 }), "does not fit"},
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
	h := history(f, join(1, 2))
	for _, cmd := range []Command{put("k", "v"), appendTo("k", "v", 3, 9), get("k"), adopt(2, h[1]), start(3, h[1]), stop(2, 5), drop(2, 5), somePiece()} {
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
