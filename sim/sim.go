package sim

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"hash/fnv"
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
//  2. clients: maybe a new write goes to the current leader,
//  3. the network delivers every message whose delay has passed,
//  4. every running node ticks.
//
// Whenever a node produces a Ready, the simulator handles it the way a real
// server must: save HardState and entries to the node's "disk", then send
// the messages, then apply committed entries to the node's state machine (a
// list of applied commands), then Advance. A crash loses everything except
// the disk; after a restart the node re-applies its committed entries.
//
// While it runs, the simulator acts as a referee and records an EvViolation
// event if any of these Raft guarantees breaks:
//
//   - Election Safety: at most one leader per term (and one vote per node
//     per term).
//   - Log Matching: two logs with an entry of the same index and term are
//     identical up to that entry.
//   - Leader Completeness: an entry committed in a term is in the log of
//     every leader of a later term.
//   - State Machine Safety: no two nodes apply different commands at the
//     same index, and every node applies indexes in order without gaps.
type Sim struct {
	cfg Config
	rng *rand.Rand
	now int

	nodes []*simNode // nodes[i] has ID i+1
	queue []envelope // messages in flight
	seq   uint64     // tie-breaker so equal delivery times keep send order

	writes  int           // client writes added to a leader's log
	pending *pendingWrite // a write waiting for a leader

	events     []Event
	leaders    map[uint64]uint64        // term -> the node that won it
	grants     map[voteKey]uint64       // (voter, term) -> candidate it voted for
	received   map[voteKey][]uint64     // (candidate, term) -> voters whose grants arrived
	entries    map[entryKey]entryRecord // (index, term) -> history hash, for Log Matching
	committed  map[uint64]commitRecord  // term -> furthest commit made in it, for Leader Completeness
	appliedAt  map[uint64]appliedRecord // index -> what was applied there, for State Machine Safety
	lastReject map[uint64]rejectKey     // node -> its last recorded rejection, to skip repeats
	violations int

	stats Stats
}

// Stats counts what happened during a run.
type Stats struct {
	Sent        int // messages handed to the network
	Dropped     int // lost by the network on purpose
	LostToCrash int // arrived at a node that was down
	Delivered   int // handed to a running node
	Elections   int // times a node became a candidate
	Crashes     int
	Writes      int // client writes added to a leader's log
	Truncated   int // entries deleted from followers' logs because they conflicted
}

type voteKey struct{ node, term uint64 }

type entryKey struct{ index, term uint64 }

type entryRecord struct {
	hash uint64 // hash of the whole log up to and including this entry
	node uint64 // first node seen with it
}

type commitRecord struct {
	index, hash uint64
	leader      uint64
}

type appliedRecord struct {
	term uint64
	data string
	node uint64
}

type rejectKey struct{ leader, term, index uint64 }

type pendingWrite struct{ data string }

// AppliedEntry is one entry a node's state machine has applied.
type AppliedEntry struct {
	Index, Term uint64
	Data        string // empty for a leader's no-op
}

type simNode struct {
	id        uint64
	node      *raft.Node // nil while crashed
	disk      disk       // survives crashes
	applied   []AppliedEntry
	downUntil int // tick at which a crashed node restarts
}

// disk is what a node has saved to stable storage.
type disk struct {
	hardState raft.HardState
	entries   []raft.Entry
	hashes    []uint64 // hashes[i]: hash of entries[0..i], for comparing logs quickly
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
		cfg:        cfg,
		rng:        rand.New(rand.NewPCG(uint64(cfg.Seed), 0x9E3779B97F4A7C15)),
		leaders:    make(map[uint64]uint64),
		grants:     make(map[voteKey]uint64),
		received:   make(map[voteKey][]uint64),
		entries:    make(map[entryKey]entryRecord),
		committed:  make(map[uint64]commitRecord),
		appliedAt:  make(map[uint64]appliedRecord),
		lastReject: make(map[uint64]rejectKey),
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
	s.clientWrites()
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

// calm reports whether the chaos has stopped (Config.CalmAt).
func (s *Sim) calm() bool { return s.cfg.CalmAt > 0 && s.now >= s.cfg.CalmAt }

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

// Log returns a copy of the log node id has saved to its disk.
func (s *Sim) Log(id uint64) []raft.Entry { return slices.Clone(s.nodes[id-1].disk.entries) }

// Applied returns the entries node id's state machine has applied since it
// last started.
func (s *Sim) Applied(id uint64) []AppliedEntry { return slices.Clone(s.nodes[id-1].applied) }

// Converged reports whether every node is running, all logs are identical,
// and every node has committed and applied its whole log.
func (s *Sim) Converged() bool {
	first := s.nodes[0]
	for _, sn := range s.nodes {
		if sn.node == nil || len(sn.disk.entries) != len(first.disk.entries) {
			return false
		}
		if n := len(sn.disk.hashes); n > 0 && sn.disk.hashes[n-1] != first.disk.hashes[n-1] {
			return false
		}
		st := sn.node.Status()
		if st.Commit != st.LastIndex || uint64(len(sn.applied)) != st.Commit {
			return false
		}
	}
	return true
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

// Stats returns counters for the run so far.
func (s *Sim) Stats() Stats { return s.stats }

// ---- faults ----

func (s *Sim) injectFaults() {
	for _, sn := range s.nodes {
		if sn.node == nil && (sn.downUntil <= s.now || s.calm()) {
			if err := s.restart(sn); err != nil {
				s.violation(Simulator, fmt.Sprintf("n%d could not restart: %v", sn.id, err))
			}
		}
	}
	if s.calm() {
		return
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
	sn.node = nil    // memory is gone; sn.disk survives
	sn.applied = nil // so is the state machine, rebuilt after restart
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
		Detail: fmt.Sprintf("term %d, %s, %d log entries, %d committed", hs.Term, vote, len(sn.disk.entries), hs.Commit)})
	return nil
}

// boot creates a fresh raft.Node from what sn has on disk.
func (s *Sim) boot(sn *simNode) error {
	peers := make([]uint64, s.cfg.Nodes)
	for i := range peers {
		peers[i] = uint64(i + 1)
	}
	n, err := raft.NewNode(raft.Config{
		ID:               sn.id,
		Peers:            peers,
		ElectionTick:     s.cfg.ElectionTick,
		HeartbeatTick:    s.cfg.HeartbeatTick,
		MaxEntriesPerMsg: s.cfg.MaxEntriesPerMsg,
		Rand:             rand.New(rand.NewPCG(s.rng.Uint64(), s.rng.Uint64())),
		HardState:        sn.disk.hardState,
		Entries:          slices.Clone(sn.disk.entries),
	})
	if err != nil {
		return fmt.Errorf("sim: boot n%d: %w", sn.id, err)
	}
	sn.node = n
	sn.downUntil = 0
	return nil
}

// ---- clients ----

// clientWrites maybe starts a new client write, and hands any waiting write
// to the current leader.
func (s *Sim) clientWrites() {
	if s.calm() {
		return
	}
	if s.pending == nil && s.cfg.WriteRate > 0 && (s.cfg.MaxWrites == 0 || s.writes < s.cfg.MaxWrites) &&
		s.rng.Float64() < s.cfg.WriteRate {
		s.pending = &pendingWrite{data: fmt.Sprintf("k%d=%d", s.rng.IntN(10), s.writes+1)}
	}
	if s.pending == nil {
		return
	}
	id, _, ok := s.Leader()
	if !ok {
		return // no leader right now; try again next tick
	}
	sn := s.nodes[id-1]
	before := sn.node.Status()
	if err := sn.node.Propose([]byte(s.pending.data)); err != nil {
		s.violation(Simulator, fmt.Sprintf("leader n%d refused a write: %v", id, err))
		return
	}
	after := sn.node.Status()
	s.writes++
	s.stats.Writes++
	s.record(Event{Kind: EvPropose, Node: id, Term: after.Term, First: after.LastIndex, Last: after.LastIndex,
		Detail: s.pending.data})
	s.pending = nil
	s.afterStep(sn, before, nil)
}

// ---- network ----

// send hands m to the network, which may drop it or delay it.
func (s *Sim) send(m raft.Message) {
	s.stats.Sent++
	if !s.calm() && s.cfg.DropRate > 0 && s.rng.Float64() < s.cfg.DropRate {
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
		s.violation(Simulator, fmt.Sprintf("n%d rejected %v: %v", sn.id, m, err))
		return
	}
	s.afterStep(sn, before, &m)
}

// ---- handling Ready ----

// afterStep runs after every Tick, Step or Propose. It handles the node's
// Ready exactly as a real server would, and records what happened.
func (s *Sim) afterStep(sn *simNode, before raft.Status, cause *raft.Message) {
	after := sn.node.Status()
	var rd raft.Ready
	hasReady := sn.node.HasReady()
	if hasReady {
		rd = sn.node.Ready()
	}

	// 1. Save to disk before anything leaves the node.
	if !rd.HardState.IsEmpty() {
		sn.disk.hardState = rd.HardState
	}
	change := s.persist(sn, rd.Entries)

	// Tell the story and check safety, using what is now on disk.
	s.recordRoleChange(sn, before, after, cause)
	s.recordLogChange(sn, after, change, cause)
	if after.Role == raft.Leader && after.Commit > before.Commit {
		s.recordCommit(sn, before.Commit, after)
	}

	// 2. Send.
	for _, m := range rd.Messages {
		switch {
		case m.Type == raft.MsgVoteResp:
			s.recordVote(m, after, cause)
		case m.Type == raft.MsgAppResp && !m.Success && m.ConflictIndex != 0:
			s.recordReject(m, cause)
		}
		s.send(m)
	}

	// 3. Apply committed entries.
	for _, e := range rd.CommittedEntries {
		s.apply(sn, e)
	}

	// 4. Done.
	if hasReady {
		sn.node.Advance()
	}
}

// logChange describes what persist did to a node's saved log.
type logChange struct {
	first, last       uint64 // entries saved (0 if none)
	cutFirst, cutLast uint64 // entries deleted because they conflicted (0 if none)
	cutTerms          []uint64
	noop              bool // the saved entries include a no-op
}

// persist writes entries to sn's disk. An entry at index i replaces whatever
// was saved at i and after, which is how a follower's conflicting entries
// get deleted (AppendEntries receiver rule 3).
func (s *Sim) persist(sn *simNode, entries []raft.Entry) logChange {
	var ch logChange
	d := &sn.disk
	for _, e := range entries {
		if e.Index == 0 || int(e.Index) > len(d.entries)+1 {
			// A broken raft could hand out an entry that leaves a hole in
			// the log. Report it instead of crashing the referee.
			s.violation(LogMatching, fmt.Sprintf("n%d was asked to save entry %d, but its log ends at %d: that leaves a gap",
				sn.id, e.Index, len(d.entries)))
			return ch
		}
		if i := int(e.Index); i <= len(d.entries) && ch.cutFirst == 0 && d.entries[i-1].Term != e.Term {
			ch.cutFirst, ch.cutLast = e.Index, uint64(len(d.entries))
			for _, old := range d.entries[i-1:] {
				if !slices.Contains(ch.cutTerms, old.Term) {
					ch.cutTerms = append(ch.cutTerms, old.Term)
				}
			}
			s.stats.Truncated += len(d.entries) - i + 1
		}
		var prev uint64
		if e.Index > 1 {
			prev = d.hashes[e.Index-2]
		}
		h := hashEntry(prev, e)
		d.entries = append(d.entries[:e.Index-1], e)
		d.hashes = append(d.hashes[:e.Index-1], h)
		if ch.first == 0 {
			ch.first = e.Index
		}
		ch.last = e.Index
		ch.noop = ch.noop || e.IsNoop()
		s.checkLogMatching(sn.id, e, h)
	}
	return ch
}

// hashEntry extends the hash of a log by one entry. Two logs have the same
// hash at index i only if they hold the same entries 1..i.
func hashEntry(prev uint64, e raft.Entry) uint64 {
	h := fnv.New64a()
	var buf [24]byte
	binary.LittleEndian.PutUint64(buf[0:], prev)
	binary.LittleEndian.PutUint64(buf[8:], e.Index)
	binary.LittleEndian.PutUint64(buf[16:], e.Term)
	h.Write(buf[:])
	h.Write(e.Data)
	return h.Sum64()
}

// apply hands a committed entry to sn's state machine.
func (s *Sim) apply(sn *simNode, e raft.Entry) {
	if want := uint64(len(sn.applied) + 1); e.Index != want {
		s.violation(StateMachineSafety, fmt.Sprintf("n%d applied entry %d, but the next entry to apply was %d", sn.id, e.Index, want))
	}
	sn.applied = append(sn.applied, AppliedEntry{Index: e.Index, Term: e.Term, Data: string(e.Data)})

	// State Machine Safety: every node applies the same entry at an index.
	rec, seen := s.appliedAt[e.Index]
	if !seen {
		s.appliedAt[e.Index] = appliedRecord{term: e.Term, data: string(e.Data), node: sn.id}
		return
	}
	if rec.term != e.Term || rec.data != string(e.Data) {
		s.violation(StateMachineSafety, fmt.Sprintf("n%d applied %s (term %d) at index %d, but n%d applied %s (term %d) there",
			sn.id, describe(string(e.Data)), e.Term, e.Index, rec.node, describe(rec.data), rec.term))
	}
}

// ---- safety checks ----

// checkLogMatching checks the Log Matching property: an entry with a given
// index and term always sits on the same history.
func (s *Sim) checkLogMatching(node uint64, e raft.Entry, hash uint64) {
	k := entryKey{e.Index, e.Term}
	rec, seen := s.entries[k]
	if !seen {
		s.entries[k] = entryRecord{hash: hash, node: node}
		return
	}
	if rec.hash != hash {
		s.violation(LogMatching, fmt.Sprintf("n%d and n%d both have entry %d from term %d, but their logs up to it differ",
			node, rec.node, e.Index, e.Term))
	}
}

// checkLeaderCompleteness checks that a node that just became leader of
// term has every entry committed in an earlier term.
func (s *Sim) checkLeaderCompleteness(sn *simNode, term uint64) {
	terms := make([]uint64, 0, len(s.committed))
	for t := range s.committed {
		if t < term {
			terms = append(terms, t)
		}
	}
	slices.Sort(terms)
	for _, t := range terms {
		c := s.committed[t]
		if uint64(len(sn.disk.hashes)) < c.index || sn.disk.hashes[c.index-1] != c.hash {
			s.violation(LeaderCompleteness, fmt.Sprintf("n%d became leader of term %d without entry %d, which n%d committed in term %d",
				sn.id, term, c.index, c.leader, t))
			return
		}
	}
}

// ---- recording the story ----

func (s *Sim) recordRoleChange(sn *simNode, before, after raft.Status, cause *raft.Message) {
	id := sn.id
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
			s.violation(ElectionSafety, fmt.Sprintf("two leaders in term %d: n%d and n%d", after.Term, other, id))
		}
		s.leaders[after.Term] = id
		s.checkLeaderCompleteness(sn, after.Term)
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

func (s *Sim) recordLogChange(sn *simNode, after raft.Status, ch logChange, cause *raft.Message) {
	if ch.first == 0 {
		return
	}
	leader := after.Lead
	if cause != nil && cause.Type == raft.MsgApp {
		leader = cause.From
	}
	if ch.cutFirst != 0 {
		terms := make([]string, len(ch.cutTerms))
		for i, t := range ch.cutTerms {
			terms[i] = fmt.Sprint(t)
		}
		s.record(Event{Kind: EvTruncate, Node: sn.id, Term: after.Term, Peer: leader,
			First: ch.cutFirst, Last: ch.cutLast, Detail: "from term " + joinAnd(terms)})
	}
	switch {
	case after.Role == raft.Leader && ch.noop:
		s.record(Event{Kind: EvNoop, Node: sn.id, Term: after.Term, First: ch.last, Last: ch.last})
	case after.Role != raft.Leader:
		s.record(Event{Kind: EvStore, Node: sn.id, Term: after.Term, Peer: leader, First: ch.first, Last: ch.last})
	}
}

// recordReject logs why a follower rejected AppendEntries, once per probe.
func (s *Sim) recordReject(resp raft.Message, cause *raft.Message) {
	if cause == nil || cause.Type != raft.MsgApp {
		return
	}
	k := rejectKey{resp.To, resp.Term, resp.Index}
	if s.lastReject[resp.From] == k {
		return // the same probe again, retried by a heartbeat
	}
	s.lastReject[resp.From] = k
	var why string
	if resp.ConflictTerm == 0 {
		why = fmt.Sprintf("its log is too short to have entry %d (term %d), so it asks the leader to start again at entry %d",
			cause.PrevLogIndex, cause.PrevLogTerm, resp.ConflictIndex)
	} else {
		why = fmt.Sprintf("its entry %d is from term %d, not term %d; its term-%d entries start at %d, so the leader can skip back past all of them",
			cause.PrevLogIndex, resp.ConflictTerm, cause.PrevLogTerm, resp.ConflictTerm, resp.ConflictIndex)
	}
	s.record(Event{Kind: EvReject, Node: resp.From, Term: resp.Term, Peer: resp.To,
		First: cause.PrevLogIndex, Last: cause.PrevLogIndex, Detail: why})
}

// recordCommit logs a leader's commit and remembers it for the Leader
// Completeness check.
func (s *Sim) recordCommit(sn *simNode, oldCommit uint64, after raft.Status) {
	idx := after.Commit
	if idx > uint64(len(sn.disk.hashes)) {
		s.violation(StateMachineSafety, fmt.Sprintf("n%d committed entry %d, but has only saved %d entries",
			sn.id, idx, len(sn.disk.hashes)))
		return
	}
	hash := sn.disk.hashes[idx-1]
	if c, ok := s.committed[after.Term]; !ok || idx > c.index {
		s.committed[after.Term] = commitRecord{index: idx, hash: hash, leader: sn.id}
	}

	var holders []uint64
	for _, other := range s.nodes {
		if uint64(len(other.disk.hashes)) >= idx && other.disk.hashes[idx-1] == hash {
			holders = append(holders, other.id)
		}
	}
	var what []string
	for _, e := range sn.disk.entries[oldCommit:idx] {
		what = append(what, describe(string(e.Data)))
	}
	if len(what) > 4 {
		what = append(what[:3], fmt.Sprintf("%d more", len(what)-3))
	}
	s.record(Event{Kind: EvCommit, Node: sn.id, Term: after.Term, First: oldCommit + 1, Last: idx,
		Detail: fmt.Sprintf("%s. %s %s, a majority, so %s can never be lost", joinAnd(what), nodeList(holders), pick(idx == oldCommit+1, "have it", "have them"), pick(idx == oldCommit+1, "it", "they"))})
}

// recordVote logs a vote decision and checks that no node votes for two
// candidates in one term.
func (s *Sim) recordVote(resp raft.Message, voter raft.Status, cause *raft.Message) {
	voterID, candidate, term := resp.From, resp.To, resp.Term
	if resp.VoteGranted {
		k := voteKey{voterID, term}
		if prev, ok := s.grants[k]; ok && prev != candidate {
			s.violation(ElectionSafety, fmt.Sprintf("n%d voted for both n%d and n%d in term %d", voterID, prev, candidate, term))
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
	case cause != nil:
		why = fmt.Sprintf("its log (last entry %d, term %d) is more up to date than n%d's (last entry %d, term %d)",
			voter.LastIndex, voter.LastTerm, candidate, cause.LastLogIndex, cause.LastLogTerm)
	}
	s.record(Event{Kind: EvVoteRefused, Node: voterID, Term: term, Peer: candidate, Detail: why})
}

// describe names an entry's command for the story.
func describe(data string) string {
	if data == "" {
		return "a no-op"
	}
	return data
}

func (s *Sim) violation(property, detail string) {
	s.violations++
	s.record(Event{Kind: EvViolation, Property: property, Detail: detail})
}

func (s *Sim) record(e Event) {
	e.Tick = s.now
	s.events = append(s.events, e)
}

// pick returns a if cond is true, else b.
func pick(cond bool, a, b string) string {
	if cond {
		return a
	}
	return b
}
