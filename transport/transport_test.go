package transport

import (
	"context"
	"errors"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/gopal089/quorum/internal/testport"
	"github.com/gopal089/quorum/proto/raftpb"
	"github.com/gopal089/quorum/raft"
)

// TestProtoMatchesRaftTypes fills every field of raft.Message with a
// distinct value and checks it survives the trip through protobuf, and that
// the .proto has exactly as many fields. Adding a field to raft.Message
// without adding it to proto/raft.proto fails here.
func TestProtoMatchesRaftTypes(t *testing.T) {
	var m raft.Message
	v := reflect.ValueOf(&m).Elem()
	for i := range v.NumField() {
		f := v.Field(i)
		switch f.Kind() {
		case reflect.Uint64:
			f.SetUint(uint64(100 + i))
		case reflect.Uint8: // MessageType
			f.SetUint(uint64(raft.MsgAppResp))
		case reflect.Bool:
			f.SetBool(true)
		case reflect.Slice: // Entries
			f.Set(reflect.ValueOf([]raft.Entry{{Index: 7, Term: 3, Data: []byte("x")}, {Index: 8, Term: 3}}))
		case reflect.Struct: // Snapshot
			f.Set(reflect.ValueOf(raft.Snapshot{Index: 9, Term: 4, Data: []byte("state")}))
		default:
			t.Fatalf("raft.Message.%s has kind %v; teach this test (and convert.go) about it", v.Type().Field(i).Name, f.Kind())
		}
	}
	got, err := fromPB(toPB(m))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, m) {
		t.Fatalf("round trip lost data:\n got  %+v\n want %+v", got, m)
	}

	if pbFields, goFields := (&raftpb.Message{}).ProtoReflect().Descriptor().Fields().Len(), v.NumField(); pbFields != goFields {
		t.Fatalf("raftpb.Message has %d fields, raft.Message has %d", pbFields, goFields)
	}
	if pbFields, goFields := (&raftpb.Snapshot{}).ProtoReflect().Descriptor().Fields().Len(), reflect.TypeFor[raft.Snapshot]().NumField(); pbFields != goFields {
		t.Fatalf("raftpb.Snapshot has %d fields, raft.Snapshot has %d", pbFields, goFields)
	}
	for _, typ := range []raft.MessageType{raft.MsgVote, raft.MsgVoteResp, raft.MsgApp, raft.MsgAppResp, raft.MsgSnap, raft.MsgPreVote, raft.MsgPreVoteResp} {
		if got := raftpb.MessageType(typ).String(); got == "" || got == raftpb.MessageType_MESSAGE_TYPE_UNSPECIFIED.String() {
			t.Fatalf("raft message type %v has no protobuf counterpart", typ)
		}
	}
}

func TestFromPBRejectsUnknownTypes(t *testing.T) {
	for _, typ := range []raftpb.MessageType{raftpb.MessageType_MESSAGE_TYPE_UNSPECIFIED, 99} {
		if _, err := fromPB(&raftpb.Message{Type: typ}); err == nil {
			t.Errorf("fromPB accepted type %v", typ)
		}
	}
}

// inbox collects delivered messages.
type inbox struct {
	mu   sync.Mutex
	msgs []raft.Message
	ch   chan struct{}
}

func newInbox() *inbox { return &inbox{ch: make(chan struct{}, 1)} }

func (b *inbox) deliver(_ context.Context, m raft.Message) error {
	b.mu.Lock()
	b.msgs = append(b.msgs, m)
	b.mu.Unlock()
	select {
	case b.ch <- struct{}{}:
	default:
	}
	return nil
}

func (b *inbox) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.msgs)
}

// waitFor waits until at least n messages arrived and returns them.
func (b *inbox) waitFor(t *testing.T, n int, within time.Duration) []raft.Message {
	t.Helper()
	deadline := time.After(within)
	for b.count() < n {
		select {
		case <-b.ch:
		case <-deadline:
			t.Fatalf("got %d messages within %v, want %d", b.count(), within, n)
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]raft.Message(nil), b.msgs...)
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", testport.Addr(t))
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func start(t *testing.T, cfg Config) *Transport {
	t.Helper()
	tr, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tr.Close() })
	return tr
}

func heartbeat(from, to uint64, term uint64) raft.Message {
	return raft.Message{Type: raft.MsgApp, From: from, To: to, Term: term}
}

func TestSendAndReceive(t *testing.T) {
	l1, l2 := listen(t), listen(t)
	in1, in2 := newInbox(), newInbox()
	peers := map[uint64]string{1: l1.Addr().String(), 2: l2.Addr().String()}
	t1 := start(t, Config{ID: 1, Peers: peers, Listener: l1, Deliver: in1.deliver})
	t2 := start(t, Config{ID: 2, Peers: peers, Listener: l2, Deliver: in2.deliver})

	big := raft.Entry{Index: 1, Term: 1, Data: make([]byte, 1<<20)}
	var sent []raft.Message
	for term := uint64(1); term <= 20; term++ {
		m := heartbeat(1, 2, term)
		if term == 5 {
			m.Entries = []raft.Entry{big}
		}
		sent = append(sent, m)
	}
	t1.Send(sent)
	got := in2.waitFor(t, len(sent), 5*time.Second)
	for i := range sent {
		if got[i].Term != sent[i].Term || len(got[i].Entries) != len(sent[i].Entries) {
			t.Fatalf("message %d = %v, want %v (in order)", i, got[i], sent[i])
		}
	}

	t2.Send([]raft.Message{{Type: raft.MsgAppResp, From: 2, To: 1, Term: 20, Success: true, Index: 1}})
	if back := in1.waitFor(t, 1, 5*time.Second); !back[0].Success || back[0].From != 2 {
		t.Fatalf("reply = %v", back[0])
	}
	st := waitStats(t1, 2, func(st PeerStats) bool { return st.Sent == uint64(len(sent)) && st.Reachable })
	if st.Sent != uint64(len(sent)) || !st.Reachable {
		t.Fatalf("stats for n2 = %+v", st)
	}
}

// waitStats waits up to 5 seconds for tr's stats about peer id to satisfy
// ok, and returns the last stats seen. A peer's stats change when a call
// returns, a moment after the receiver may already have the messages.
func waitStats(tr *Transport, id uint64, ok func(PeerStats) bool) PeerStats {
	deadline := time.Now().Add(5 * time.Second)
	for {
		st := tr.Stats()[id]
		if ok(st) || time.Now().After(deadline) {
			return st
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// blackHole accepts TCP connections and never answers, like a frozen node.
func blackHole(t *testing.T) string {
	t.Helper()
	l := listen(t)
	var conns []net.Conn
	var mu sync.Mutex
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		l.Close()
		mu.Lock()
		for _, c := range conns {
			c.Close()
		}
		mu.Unlock()
	})
	return l.Addr().String()
}

func TestSlowPeerDoesNotBlockOthers(t *testing.T) {
	l1, l2 := listen(t), listen(t)
	in2 := newInbox()
	peers := map[uint64]string{1: l1.Addr().String(), 2: l2.Addr().String(), 3: blackHole(t), 4: "127.0.0.1:1"}
	t1 := start(t, Config{ID: 1, Peers: peers, Listener: l1, Deliver: newInbox().deliver,
		SendTimeout: 500 * time.Millisecond, QueueSize: 16})
	start(t, Config{ID: 2, Peers: peers, Listener: l2, Deliver: in2.deliver})

	// n3 never answers and n4 refuses connections. Flood them, and check
	// that Send stays instant and n2 still gets its messages promptly.
	for round := range 20 {
		var msgs []raft.Message
		for range 50 {
			msgs = append(msgs, heartbeat(1, 3, 1), heartbeat(1, 4, 1))
		}
		msgs = append(msgs, heartbeat(1, 2, uint64(round+1)))
		start := time.Now()
		t1.Send(msgs)
		if d := time.Since(start); d > 50*time.Millisecond {
			t.Fatalf("Send blocked for %v", d)
		}
		in2.waitFor(t, round+1, 300*time.Millisecond)
	}

	// The frozen peer is marked unreachable once its first call times out.
	deadline := time.Now().Add(2 * time.Second)
	for t1.Stats()[3].Reachable && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	st := t1.Stats()
	if st[3].Reachable || st[4].Reachable {
		t.Fatalf("dead peers reported reachable: %+v", st)
	}
	if st[3].Dropped == 0 || st[4].Dropped == 0 {
		t.Fatalf("full queues to dead peers dropped nothing: %+v", st)
	}
}

func TestReconnectsAfterPeerRestarts(t *testing.T) {
	l1, l2 := listen(t), listen(t)
	addr2 := l2.Addr().String()
	peers := map[uint64]string{1: l1.Addr().String(), 2: addr2}
	t1 := start(t, Config{ID: 1, Peers: peers, Listener: l1, Deliver: newInbox().deliver})
	in2 := newInbox()
	t2, err := New(Config{ID: 2, Peers: peers, Listener: l2, Deliver: in2.deliver})
	if err != nil {
		t.Fatal(err)
	}
	t1.Send([]raft.Message{heartbeat(1, 2, 1)})
	in2.waitFor(t, 1, 5*time.Second)

	t2.Close() // n2 goes down
	for range 5 {
		t1.Send([]raft.Message{heartbeat(1, 2, 2)})
		time.Sleep(50 * time.Millisecond)
	}
	if t1.Stats()[2].Reachable {
		t.Fatal("n2 still reported reachable after it stopped")
	}

	// n2 comes back on the same address.
	l2b, err := net.Listen("tcp", addr2)
	if err != nil {
		t.Fatal(err)
	}
	in2b := newInbox()
	start(t, Config{ID: 2, Peers: peers, Listener: l2b, Deliver: in2b.deliver})
	deadline := time.Now().Add(5 * time.Second)
	for in2b.count() == 0 && time.Now().Before(deadline) {
		t1.Send([]raft.Message{heartbeat(1, 2, 3)}) // like Raft's heartbeats
		time.Sleep(20 * time.Millisecond)
	}
	if in2b.count() == 0 {
		t.Fatal("no message reached the restarted peer within 5s")
	}
	if !waitStats(t1, 2, func(st PeerStats) bool { return st.Reachable }).Reachable {
		t.Fatal("restarted peer not reported reachable")
	}
}

func TestRefusesMisaddressedMessages(t *testing.T) {
	l := listen(t)
	in := newInbox()
	start(t, Config{ID: 2, Peers: map[uint64]string{}, Listener: l, Deliver: in.deliver})

	conn, err := grpc.NewClient(l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := raftpb.NewRaftClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for name, m := range map[string]*raftpb.Message{
		"wrong receiver": toPB(heartbeat(1, 3, 1)),
		"unknown type":   {Type: 42, From: 1, To: 2},
	} {
		_, err := client.Send(ctx, &raftpb.Batch{Messages: []*raftpb.Message{m}})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: Send = %v, want InvalidArgument", name, err)
		}
	}
	if in.count() != 0 {
		t.Fatalf("delivered %d bad messages", in.count())
	}
}

func TestDeliverFailureIsReportedToSender(t *testing.T) {
	l1, l2 := listen(t), listen(t)
	peers := map[uint64]string{1: l1.Addr().String(), 2: l2.Addr().String()}
	t1 := start(t, Config{ID: 1, Peers: peers, Listener: l1, Deliver: newInbox().deliver})
	start(t, Config{ID: 2, Peers: peers, Listener: l2, Deliver: func(context.Context, raft.Message) error {
		return errors.New("node is shutting down")
	}})
	t1.Send([]raft.Message{heartbeat(1, 2, 1)})
	deadline := time.Now().Add(5 * time.Second)
	for t1.Stats()[2].Failed == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if st := t1.Stats()[2]; st.Failed == 0 || st.Reachable {
		t.Fatalf("stats = %+v, want the failed delivery counted", st)
	}
}

func TestNewValidatesConfig(t *testing.T) {
	if _, err := New(Config{ID: 1}); err == nil {
		t.Fatal("New without a listener succeeded")
	}
	l := listen(t)
	defer l.Close()
	if _, err := New(Config{ID: 1, Listener: l}); err == nil {
		t.Fatal("New without a Deliver function succeeded")
	}
}

// TestReachesARestartedPeerQuickly checks that after a long outage the
// transport still tries the peer every MaxRetryDelay, so a node that comes
// back hears from the leader before its election timer runs out.
func TestReachesARestartedPeerQuickly(t *testing.T) {
	l1, l2 := listen(t), listen(t)
	addr2 := l2.Addr().String()
	l2.Close() // n2 starts out down
	peers := map[uint64]string{1: l1.Addr().String(), 2: addr2}
	t1 := start(t, Config{ID: 1, Peers: peers, Listener: l1, Deliver: newInbox().deliver,
		MaxRetryDelay: 50 * time.Millisecond})

	stop := make(chan struct{})
	defer close(stop)
	go func() { // a leader heartbeats every 10 ms
		for {
			select {
			case <-stop:
				return
			case <-time.After(10 * time.Millisecond):
				t1.Send([]raft.Message{heartbeat(1, 2, 1)})
			}
		}
	}()
	time.Sleep(time.Second) // long enough for any back-off to reach its cap

	l2b, err := net.Listen("tcp", addr2)
	if err != nil {
		t.Fatal(err)
	}
	in2 := newInbox()
	back := time.Now()
	start(t, Config{ID: 2, Peers: peers, Listener: l2b, Deliver: in2.deliver})
	in2.waitFor(t, 1, 2*time.Second)
	if took := time.Since(back); took > 500*time.Millisecond {
		t.Fatalf("first message reached the restarted peer after %v; with MaxRetryDelay 50ms it should take well under 500ms", took)
	} else {
		t.Logf("restarted peer reached after %v", took.Round(time.Millisecond))
	}
}

// TestPeersCanBeHostNames checks that a peer given by host name (as in
// Docker, "node3:9000") is reached; the name is looked up on every dial.
func TestPeersCanBeHostNames(t *testing.T) {
	l1, l2 := listen(t), listen(t)
	_, port, err := net.SplitHostPort(l2.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	in2 := newInbox()
	peers := map[uint64]string{1: l1.Addr().String(), 2: net.JoinHostPort("localhost", port)}
	t1 := start(t, Config{ID: 1, Peers: peers, Listener: l1, Deliver: newInbox().deliver})
	start(t, Config{ID: 2, Peers: peers, Listener: l2, Deliver: in2.deliver})
	t1.Send([]raft.Message{heartbeat(1, 2, 1)})
	in2.waitFor(t, 1, 5*time.Second)
}
