package sim

import (
	"cmp"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/gopal089/quorum/raft"
)

// Sim runs a whole Raft cluster inside one goroutine, with a fake clock and
// a fake network. Nothing in it reads the real clock or uses real sockets,
// and every random choice comes from one seeded generator, so a run is fully
// determined by its Config.
//
// Each call to Step is one tick of the clock:
//
//  1. faults: crashed nodes whose downtime is over restart; then the
//     configured crashes may happen,
//  2. the network delivers every message whose delay has passed,
//  3. every running node ticks.
//
// Whenever a node produces a Ready, the simulator handles it the way a real
// server must: save HardState and entries to the node's "disk", then send
// the messages, then Advance. A crash loses everything except the disk.
//
// While it runs, the simulator checks two safety properties and records an
// EvViolation event if either breaks: at most one leader per term (Election
// Safety), and at most one vote per node per term.
type Sim struct {
	cfg Config
	rng *rand.Rand
	now int

	nodes []*simNode // nodes[i] has ID i+1
	queue []envelope // messages in flight
	seq   uint64     // tie-breaker so equal delivery times keep send order

	events     []Event
	leaders    map[uint64]uint64    // term -> the node that won it
	grants     map[voteKey]uint64   // (voter, term) -> candidate it voted for
	received   map[voteKey][]uint64 // (candidate, term) -> voters whose grants arrived
	violations int

	stats Stats
}

// Stats counts what happened to messages and nodes during a run.
type Stats struct {
	Sent        int // messages handed to the network
	Dropped     int // lost by the network on purpose
	LostToCrash int // arrived at a node that was down
	Delivered   int // handed to a running node
	Elections   int // times a node became a candidate
	Crashes     int
}

type voteKey struct{ node, term uint64 }

type simNode struct {
	id        uint64
	node      *raft.Node // nil while crashed
	disk      disk       // survives crashes
	downUntil int        // tick at which a crashed node restarts
}

// disk is what a node has saved to stable storage.
type disk struct {
	hardState raft.HardState
	entries   []raft.Entry
}

type envelope struct {
	at  int    // tick at which the message arrives
	seq uint64 // send order
	msg raft.Message
}

const forever = math.MaxInt

// New creates a simulator. Zero fields in cfg get their defaults.
func New(cfg Config) (*Sim, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	s := &Sim{
		cfg:      cfg,
		rng:      rand.New(rand.NewPCG(uint64(cfg.Seed), 0x9E3779B97F4A7C15)),
		leaders:  make(map[uint64]uint64),
		grants:   make(map[voteKey]uint64),
		received: make(map[voteKey][]uint64),
	}
	for i := range cfg.Nodes {
		sn := &simNode{id: uint64(i + 1)}
		if err := s.boot(sn); err != nil {
			return nil, err
		}
		s.nodes = append(s.nodes, sn)
	}
	return s, nil
}

// Config returns the configuration in use, with defaults filled in.
func (s *Sim) Config() Config { return s.cfg }

// Now returns the current tick.
func (s *Sim) Now() int { return s.now }

// Run advances the simulation by the given number of ticks.
func (s *Sim) Run(ticks int) {
	for range ticks {
		s.Step()
	}
}

// RunUntil steps until cond returns true (checked before each tick) or
// maxTicks pass. It reports whether cond became true.
func (s *Sim) RunUntil(cond func() bool, maxTicks int) bool {
	for range maxTicks {
		if cond() {
			return true
		}
		s.Step()
	}
	return cond()
}

// Step advances the simulation by one tick.
func (s *Sim) Step() {
	s.now++
	s.injectFaults()
	s.deliverDue()
	for _, sn := range s.nodes {
		if sn.node == nil {
			continue
		}
		before := sn.node.Status()
		sn.node.Tick()
		s.afterStep(sn, before, nil)
	}
}

// Leader returns the running leader with the highest term, if any. (A
// crashed-and-isolated old leader may briefly still think it leads an older
// term; the highest term wins.)
func (s *Sim) Leader() (id, term uint64, ok bool) {
	for _, sn := range s.nodes {
		if sn.node == nil {
			continue
		}
		if st := sn.node.Status(); st.Role == raft.Leader && st.Term > term {
			id, term, ok = sn.id, st.Term, true
		}
	}
	return id, term, ok
}

// Status returns the status of node id, and false if it is down.
func (s *Sim) Status(id uint64) (raft.Status, bool) {
	sn := s.nodes[id-1]
	if sn.node == nil {
		return raft.Status{}, false
	}
	return sn.node.Status(), true
}

// Crash stops node id until Restart is called. Its saved state survives;
// everything else is lost.
func (s *Sim) Crash(id uint64) { s.crash(s.nodes[id-1], forever) }

// Restart boots a crashed node from its saved state.
func (s *Sim) Restart(id uint64) error {
	sn := s.nodes[id-1]
	if sn.node != nil {
		return fmt.Errorf("sim: n%d is already running", id)
	}
	return s.restart(sn)
}

// Events returns everything notable that has happened so far.
func (s *Sim) Events() []Event { return slices.Clone(s.events) }

// EventLog returns the events as text, one per line.
func (s *Sim) EventLog() string {
	var b strings.Builder
	for _, e := range s.events {
		b.WriteString(e.String())
		b.WriteByte('\n')
	}
	return b.String()
}

// Violations returns the safety violations seen so far. A correct Raft
// implementation never has any.
func (s *Sim) Violations() []Event {
	var out []Event
	for _, e := range s.events {
		if e.Kind == EvViolation {
			out = append(out, e)
		}
	}
	return out
}

// Stats returns message and crash counters.
func (s *Sim) Stats() Stats { return s.stats }

// ---- faults ----

func (s *Sim) injectFaults() {
	for _, sn := range s.nodes {
		if sn.node == nil && sn.downUntil <= s.now {
			if err := s.restart(sn); err != nil {
				s.violation(fmt.Sprintf("n%d could not restart: %v", sn.id, err))
			}
		}
	}
	if every := s.cfg.LeaderCrashEvery; every > 0 && s.now%every == 0 {
		if id, _, ok := s.Leader(); ok && s.downCount() < s.cfg.MaxDown {
			s.crash(s.nodes[id-1], s.downtime())
		}
	}
	if s.cfg.CrashRate > 0 && s.rng.Float64() < s.cfg.CrashRate && s.downCount() < s.cfg.MaxDown {
		var up []*simNode
		for _, sn := range s.nodes {
			if sn.node != nil {
				up = append(up, sn)
			}
		}
		if len(up) > 0 {
			s.crash(up[s.rng.IntN(len(up))], s.downtime())
		}
	}
}

func (s *Sim) downtime() int {
	return s.cfg.MinDowntime + s.rng.IntN(s.cfg.MaxDowntime-s.cfg.MinDowntime+1)
}

func (s *Sim) downCount() int {
	n := 0
	for _, sn := range s.nodes {
		if sn.node == nil {
			n++
		}
	}
	return n
}

func (s *Sim) crash(sn *simNode, downtime int) {
	if sn.node == nil {
		return
	}
	sn.node = nil // memory is gone; sn.disk survives
	s.stats.Crashes++
	detail := ""
	sn.downUntil = forever
	if downtime != forever {
		sn.downUntil = s.now + downtime
		detail = fmt.Sprintf(" (down for %d ticks)", downtime)
	}
	s.record(Event{Kind: EvCrash, Node: sn.id, Detail: detail})
}

func (s *Sim) restart(sn *simNode) error {
	if err := s.boot(sn); err != nil {
		return err
	}
	hs := sn.disk.hardState
	vote := "no vote"
	if hs.Vote != raft.None {
		vote = fmt.Sprintf("voted for n%d", hs.Vote)
	}
	s.record(Event{Kind: EvRestart, Node: sn.id, Term: hs.Term,
		Detail: fmt.Sprintf("term %d, %s", hs.Term, vote)})
	return nil
}

// boot creates a fresh raft.Node from what sn has on disk.
func (s *Sim) boot(sn *simNode) error {
	peers := make([]uint64, s.cfg.Nodes)
	for i := range peers {
		peers[i] = uint64(i + 1)
	}
	n, err := raft.NewNode(raft.Config{
		ID:            sn.id,
		Peers:         peers,
		ElectionTick:  s.cfg.ElectionTick,
		HeartbeatTick: s.cfg.HeartbeatTick,
		Rand:          rand.New(rand.NewPCG(s.rng.Uint64(), s.rng.Uint64())),
		HardState:     sn.disk.hardState,
		Entries:       sn.disk.entries,
	})
	if err != nil {
		return fmt.Errorf("sim: boot n%d: %w", sn.id, err)
	}
	sn.node = n
	sn.downUntil = 0
	return nil
}

// ---- network ----

// send hands m to the network, which may drop it or delay it.
func (s *Sim) send(m raft.Message) {
	s.stats.Sent++
	if s.cfg.DropRate > 0 && s.rng.Float64() < s.cfg.DropRate {
		s.stats.Dropped++
		return
	}
	delay := s.cfg.MinDelay + s.rng.IntN(s.cfg.MaxDelay-s.cfg.MinDelay+1)
	s.seq++
	s.queue = append(s.queue, envelope{at: s.now + delay, seq: s.seq, msg: m})
}

// deliverDue delivers every message whose arrival tick has come, earliest
// first. Random delays mean messages can arrive in a different order than
// they were sent.
func (s *Sim) deliverDue() {
	var due, later []envelope
	for _, e := range s.queue {
		if e.at <= s.now {
			due = append(due, e)
		} else {
			later = append(later, e)
		}
	}
	s.queue = later
	slices.SortFunc(due, func(a, b envelope) int {
		return cmp.Or(cmp.Compare(a.at, b.at), cmp.Compare(a.seq, b.seq))
	})
	for _, e := range due {
		s.deliver(e.msg)
	}
}

func (s *Sim) deliver(m raft.Message) {
	sn := s.nodes[m.To-1]
	if sn.node == nil {
		s.stats.LostToCrash++
		return
	}
	s.stats.Delivered++
	if m.Type == raft.MsgVoteResp && m.VoteGranted {
		k := voteKey{m.To, m.Term}
		s.received[k] = append(s.received[k], m.From)
	}
	before := sn.node.Status()
	if err := sn.node.Step(m); err != nil {
		s.violation(fmt.Sprintf("n%d rejected %v: %v", sn.id, m, err))
		return
	}
	s.afterStep(sn, before, &m)
}

// ---- handling Ready, and watching for interesting changes ----

// afterStep runs after every Tick or Step: it records role changes, then
// handles the node's Ready exactly as a real server would.
func (s *Sim) afterStep(sn *simNode, before raft.Status, cause *raft.Message) {
	after := sn.node.Status()
	s.recordRoleChange(sn.id, before, after, cause)

	if !sn.node.HasReady() {
		return
	}
	rd := sn.node.Ready()
	// 1. Save to disk before anything leaves the node.
	if !rd.HardState.IsEmpty() {
		sn.disk.hardState = rd.HardState
	}
	for _, e := range rd.Entries {
		// A new entry at index i replaces whatever was saved at i and after.
		sn.disk.entries = append(sn.disk.entries[:e.Index-1], e)
	}
	// 2. Send.
	for _, m := range rd.Messages {
		if m.Type == raft.MsgVoteResp {
			s.recordVote(m, after, cause)
		}
		s.send(m)
	}
	// 3. Apply committed entries: nothing to apply to yet.
	// 4. Done.
	sn.node.Advance()
}

func (s *Sim) recordRoleChange(id uint64, before, after raft.Status, cause *raft.Message) {
	// A node votes for itself in a newer term only when it starts an
	// election.
	if after.Term > before.Term && after.Vote == id {
		s.stats.Elections++
		s.record(Event{Kind: EvCampaign, Node: id, Term: after.Term})
	}

	if after.Role == raft.Leader && (before.Role != raft.Leader || before.Term != after.Term) {
		k := voteKey{id, after.Term}
		voters := append([]uint64{id}, s.received[k]...)
		slices.Sort(voters)
		voters = slices.Compact(voters)
		s.record(Event{Kind: EvLeader, Node: id, Term: after.Term, Voters: voters})
		if other, ok := s.leaders[after.Term]; ok && other != id {
			s.violation(fmt.Sprintf("two leaders in term %d: n%d and n%d", after.Term, other, id))
		}
		s.leaders[after.Term] = id
	}

	if before.Role != raft.Follower && after.Role == raft.Follower {
		var why string
		switch {
		case after.Term > before.Term && cause != nil:
			why = fmt.Sprintf("n%d is already in term %d (it was in term %d)", cause.From, after.Term, before.Term)
		case after.Term > before.Term:
			why = fmt.Sprintf("it moved to term %d", after.Term)
		default:
			why = fmt.Sprintf("n%d already won term %d", after.Lead, after.Term)
		}
		was := "candidate"
		if before.Role == raft.Leader {
			was = "leader"
		}
		s.record(Event{Kind: EvStepDown, Node: id, Term: after.Term, Detail: fmt.Sprintf("was %s, %s", was, why)})
	}
}

// recordVote logs a vote decision and checks that no node votes for two
// candidates in one term.
func (s *Sim) recordVote(resp raft.Message, voter raft.Status, cause *raft.Message) {
	voterID, candidate, term := resp.From, resp.To, resp.Term
	if resp.VoteGranted {
		k := voteKey{voterID, term}
		if prev, ok := s.grants[k]; ok && prev != candidate {
			s.violation(fmt.Sprintf("n%d voted for both n%d and n%d in term %d", voterID, prev, candidate, term))
		}
		s.grants[k] = candidate
		s.record(Event{Kind: EvVote, Node: voterID, Term: term, Peer: candidate})
		return
	}

	why := "its own log is more up to date"
	switch {
	case cause != nil && cause.Term < term:
		why = fmt.Sprintf("n%d's term %d is out of date", candidate, cause.Term)
		term = cause.Term
	case voter.Vote == voterID:
		why = "it is a candidate itself and voted for itself"
		if voter.Role == raft.Leader {
			why = "it is already the leader of this term"
		}
	case voter.Vote != raft.None && voter.Vote != candidate:
		why = fmt.Sprintf("it already voted for n%d", voter.Vote)
	}
	s.record(Event{Kind: EvVoteRefused, Node: voterID, Term: term, Peer: candidate, Detail: why})
}

func (s *Sim) violation(detail string) {
	s.violations++
	s.record(Event{Kind: EvViolation, Detail: detail})
}

func (s *Sim) record(e Event) {
	e.Tick = s.now
	s.events = append(s.events, e)
}
