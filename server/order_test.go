package server

import (
	"fmt"
	"sync"
	"testing"

	"github.com/gopal089/quorum/internal/bugs"
	"github.com/gopal089/quorum/raft"
)

// recordingPersister wraps the real storage and remembers what has truly
// been saved (and fsynced) so far.
type recordingPersister struct {
	inner persister
	mu    sync.Mutex
	hs    raft.HardState
	terms []uint64 // terms[i] is the term of saved entry i+1
}

func (r *recordingPersister) Save(hs raft.HardState, entries []raft.Entry) error {
	if err := r.inner.Save(hs, entries); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !hs.IsEmpty() {
		r.hs = hs
	}
	for _, e := range entries {
		r.terms = append(r.terms[:e.Index-1], e.Term)
	}
	return nil
}

func (r *recordingPersister) SaveSnapshot(snap raft.Snapshot) error {
	return r.inner.SaveSnapshot(snap)
}

func (r *recordingPersister) snapshot() (raft.HardState, uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.hs, uint64(len(r.terms))
}

// orderChecker collects what the checking senders find.
type orderChecker struct {
	mu         sync.Mutex
	checked    map[string]int
	violations []string
}

func (o *orderChecker) record(kind, violation string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.checked[kind]++
	if violation != "" && len(o.violations) < 10 {
		o.violations = append(o.violations, violation)
	}
}

// checkingSender inspects every message just before it leaves the node:
// whatever the message tells another node must already be saved, or a
// crash right after sending could make the node break its word.
type checkingSender struct {
	inner sender
	saved *recordingPersister
	node  uint64
	check *orderChecker
}

func (c *checkingSender) Send(msgs []raft.Message) {
	hs, lastSaved := c.saved.snapshot()
	for _, m := range msgs {
		kind, problem := m.Type.String(), ""
		switch {
		case m.Type == raft.MsgPreVote || m.Type == raft.MsgPreVoteResp:
			// A pre-vote promises nothing: it speaks of the next term
			// without moving to it, and changes no saved state.
		case m.Term > hs.Term:
			problem = fmt.Sprintf("it carries term %d, but the saved term is %d", m.Term, hs.Term)
		case m.Type == raft.MsgVote && (hs.Vote != m.From || hs.Term != m.Term):
			problem = fmt.Sprintf("the candidate's vote for itself in term %d is not saved (saved: %+v)", m.Term, hs)
		case m.Type == raft.MsgVoteResp && m.VoteGranted && (hs.Vote != m.To || hs.Term != m.Term):
			kind = "granted vote"
			problem = fmt.Sprintf("the vote for n%d in term %d is not saved (saved: %+v)", m.To, m.Term, hs)
		case m.Type == raft.MsgAppResp && m.Success && lastSaved < m.Index:
			kind = "acknowledged entries"
			problem = fmt.Sprintf("it acknowledges entry %d, but only %d entries are saved", m.Index, lastSaved)
		case m.Type == raft.MsgApp && len(m.Entries) > 0 && lastSaved < m.Entries[len(m.Entries)-1].Index:
			kind = "entries sent"
			problem = fmt.Sprintf("it ships entry %d, but only %d entries are saved", m.Entries[len(m.Entries)-1].Index, lastSaved)
		case m.Type == raft.MsgVoteResp && m.VoteGranted:
			kind = "granted vote"
		case m.Type == raft.MsgAppResp && m.Success:
			kind = "acknowledged entries"
		case m.Type == raft.MsgApp && len(m.Entries) > 0:
			kind = "entries sent"
		}
		if problem != "" {
			problem = fmt.Sprintf("n%d sent %v before saving: %s", c.node, m, problem)
		}
		c.check.record(kind, problem)
	}
	c.inner.Send(msgs)
}

// TestStateIsSavedBeforeMessagesAreSent runs a real cluster through
// elections and writes, and checks every message every node sends against
// what that node had saved at that moment. This is the property behind the
// rule "persist before send": a crash at any instant, even a power cut,
// never makes a node forget a vote it gave or an entry it acknowledged.
func TestStateIsSavedBeforeMessagesAreSent(t *testing.T) {
	check := &orderChecker{checked: make(map[string]int)}
	c := newCluster(t, 3, func(cfg *Config) {
		var rec *recordingPersister
		id := cfg.ID
		cfg.wrapPersister = func(p persister) persister {
			rec = &recordingPersister{inner: p}
			return rec
		}
		cfg.wrapSender = func(s sender) sender {
			return &checkingSender{inner: s, saved: rec, node: id, check: check}
		}
	})
	for i := range 20 {
		c.do(put(fmt.Sprintf("k%d", i), "v"))
	}
	c.stop(c.leader().id) // force another election
	for i := range 10 {
		c.do(put(fmt.Sprintf("after%d", i), "v"))
	}

	check.mu.Lock()
	defer check.mu.Unlock()
	if len(check.violations) > 0 {
		t.Fatalf("messages left nodes before their state was saved:\n%v", check.violations)
	}
	for _, kind := range []string{"RequestVote", "granted vote", "entries sent", "acknowledged entries"} {
		if check.checked[kind] == 0 {
			t.Fatalf("no %q messages were checked; the test did not exercise them: %v", kind, check.checked)
		}
	}
	t.Logf("checked: %v", check.checked)
}

// TestOrderCheckCatchesSendBeforePersist switches on planted bug (d) and
// expects the check above to notice.
func TestOrderCheckCatchesSendBeforePersist(t *testing.T) {
	check := &orderChecker{checked: make(map[string]int)}
	c := newCluster(t, 3, func(cfg *Config) {
		var rec *recordingPersister
		id := cfg.ID
		cfg.bugs = bugs.SendBeforePersist
		cfg.wrapPersister = func(p persister) persister {
			rec = &recordingPersister{inner: p}
			return rec
		}
		cfg.wrapSender = func(s sender) sender {
			return &checkingSender{inner: s, saved: rec, node: id, check: check}
		}
	})
	c.do(put("k", "v"))
	check.mu.Lock()
	defer check.mu.Unlock()
	if len(check.violations) == 0 {
		t.Fatal("the planted send-before-persist bug went unnoticed")
	}
	t.Logf("caught: %s", check.violations[0])
}
