package transport

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/gopal089/quorum/proto/raftpb"
	"github.com/gopal089/quorum/raft"
)

func snapMsg(from, to uint64, size int) raft.Message {
	data := make([]byte, size)
	r := rand.New(rand.NewPCG(uint64(size), 7))
	for i := range data {
		data[i] = byte(r.IntN(256))
	}
	return raft.Message{Type: raft.MsgSnap, From: from, To: to, Term: 3,
		Snapshot: raft.Snapshot{Index: 500, Term: 2, Data: data}}
}

// TestSnapshotIsStreamedInChunks sends a snapshot far bigger than one chunk
// together with ordinary messages: it must arrive whole, and the ordinary
// messages must not wait for it.
func TestSnapshotIsStreamedInChunks(t *testing.T) {
	l1, l2 := listen(t), listen(t)
	peers := map[uint64]string{1: l1.Addr().String(), 2: l2.Addr().String()}
	t1 := start(t, Config{ID: 1, Peers: peers, Listener: l1, Deliver: newInbox().deliver, SnapshotChunkBytes: 64 << 10})
	in2 := newInbox()
	start(t, Config{ID: 2, Peers: peers, Listener: l2, Deliver: in2.deliver})

	snap := snapMsg(1, 2, 3<<20+123) // 3 MiB and a bit: 49 chunks
	t1.Send([]raft.Message{snap, heartbeat(1, 2, 3)})
	got := in2.waitFor(t, 2, 10*time.Second)
	var gotSnap *raft.Message
	for i := range got {
		if got[i].Type == raft.MsgSnap {
			gotSnap = &got[i]
		}
	}
	if gotSnap == nil {
		t.Fatalf("no snapshot among %d messages", len(got))
	}
	if gotSnap.Snapshot.Index != 500 || gotSnap.Snapshot.Term != 2 || gotSnap.Term != 3 ||
		!bytes.Equal(gotSnap.Snapshot.Data, snap.Snapshot.Data) {
		t.Fatalf("snapshot arrived as %d@%d term %d with %d bytes; want 500@2 term 3 with %d identical bytes",
			gotSnap.Snapshot.Index, gotSnap.Snapshot.Term, gotSnap.Term, len(gotSnap.Snapshot.Data), len(snap.Snapshot.Data))
	}
	// The sender counts the snapshot when its call returns, a moment after
	// the receiver has it.
	if st := waitStats(t1, 2, func(st PeerStats) bool { return st.Snapshots == 1 }); st.Snapshots != 1 {
		t.Fatalf("stats %+v, want 1 snapshot sent", st)
	}
}

func TestSnapshotTooBigIsRefused(t *testing.T) {
	l1, l2 := listen(t), listen(t)
	peers := map[uint64]string{1: l1.Addr().String(), 2: l2.Addr().String()}
	t1 := start(t, Config{ID: 1, Peers: peers, Listener: l1, Deliver: newInbox().deliver, SnapshotChunkBytes: 1 << 10})
	in2 := newInbox()
	start(t, Config{ID: 2, Peers: peers, Listener: l2, Deliver: in2.deliver, MaxSnapshotBytes: 10 << 10})
	t1.Send([]raft.Message{snapMsg(1, 2, 20<<10)})
	deadline := time.Now().Add(5 * time.Second)
	for t1.Stats()[2].Failed == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if st := t1.Stats()[2]; st.Failed != 1 || st.Snapshots != 0 || in2.count() != 0 {
		t.Fatalf("stats %+v, %d delivered; want the oversized snapshot refused", st, in2.count())
	}
}

func TestSplitSnapshot(t *testing.T) {
	for _, tc := range []struct{ size, chunk, want int }{
		{0, 10, 1},
		{10, 10, 1},
		{11, 10, 2},
		{100, 10, 10},
	} {
		m := snapMsg(1, 2, tc.size)
		chunks := splitSnapshot(m, tc.chunk)
		if len(chunks) != tc.want {
			t.Errorf("%d bytes in chunks of %d: %d chunks, want %d", tc.size, tc.chunk, len(chunks), tc.want)
			continue
		}
		a := snapshotAssembler{maxBytes: 1 << 20}
		for _, c := range chunks {
			if err := a.add(c); err != nil {
				t.Fatalf("%d bytes: add: %v", tc.size, err)
			}
		}
		got, err := a.message()
		if err != nil || !bytes.Equal(got.Snapshot.Data, m.Snapshot.Data) || got.Snapshot.Index != 500 {
			t.Errorf("%d bytes: reassembled %+v, %v", tc.size, got.Snapshot, err)
		}
	}
}

func TestSnapshotAssemblerRejectsBadStreams(t *testing.T) {
	good := splitSnapshot(snapMsg(1, 2, 25), 10) // 3 chunks
	bad := func(edit func([]*raftpb.SnapshotChunk) []*raftpb.SnapshotChunk) []*raftpb.SnapshotChunk {
		cs := make([]*raftpb.SnapshotChunk, len(good))
		for i, c := range good {
			cs[i] = &raftpb.SnapshotChunk{Message: c.Message, Offset: c.Offset, Data: c.Data, Done: c.Done, Checksum: c.Checksum}
		}
		return edit(cs)
	}
	for name, chunks := range map[string][]*raftpb.SnapshotChunk{
		"no message first": bad(func(cs []*raftpb.SnapshotChunk) []*raftpb.SnapshotChunk { return cs[1:] }),
		"chunk missing":    bad(func(cs []*raftpb.SnapshotChunk) []*raftpb.SnapshotChunk { return append(cs[:1], cs[2]) }),
		"no last chunk":    bad(func(cs []*raftpb.SnapshotChunk) []*raftpb.SnapshotChunk { return cs[:2] }),
		"damaged data":     bad(func(cs []*raftpb.SnapshotChunk) []*raftpb.SnapshotChunk { cs[1].Data = []byte("0123456789"); return cs }),
		"two messages":     bad(func(cs []*raftpb.SnapshotChunk) []*raftpb.SnapshotChunk { cs[1].Message = cs[0].Message; return cs }),
		"chunk after done": bad(func(cs []*raftpb.SnapshotChunk) []*raftpb.SnapshotChunk { return append(cs, cs[2]) }),
		"not InstallSnapshot": bad(func(cs []*raftpb.SnapshotChunk) []*raftpb.SnapshotChunk {
			cs[0].Message = toPB(heartbeat(1, 2, 3))
			return cs
		}),
	} {
		a := snapshotAssembler{maxBytes: 1 << 20}
		var err error
		for _, c := range chunks {
			if err = a.add(c); err != nil {
				break
			}
		}
		if err == nil {
			_, err = a.message()
		}
		if !errors.Is(err, errBadSnapshotStream) {
			t.Errorf("%s: %v, want errBadSnapshotStream", name, err)
		}
	}
}
