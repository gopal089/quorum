package sim

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/gopal089/quorum/group"
	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/raft"
	"github.com/gopal089/quorum/replica"
)

// Sim runs a whole Quorum cluster, with clients, inside one goroutine, on a
// fake clock and a fake network. Nothing in it reads the real clock or uses
// real sockets, and every random choice comes from one seeded generator, so
// a run is fully determined by its Config.
//
// Each node is a real replica.Replica: the same code the server runs, from
// Raft to the key-value store and the exactly-once session table. (With
// Config.Controller it is a replica of the shard controller instead.) The
// simulator only replaces what is around it: time (Tick), the disk (which
// power cuts can interrupt), and the network (which loses, delays and
// reorders messages and can be partitioned).
//
// Each call to Step is one tick of the clock:
//
//  1. faults: crashed nodes whose downtime is over restart; partitions start
//     or heal; the configured crashes may happen,
//  2. clients start, resend or give up on operations,
//  3. the network delivers every message whose delay has passed,
//  4. every running node ticks.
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
//     same index, every node applies indexes in order without gaps, and
//     nodes that applied the same entries hold the same state.
//   - Rebalancing (shard controller only): every configuration follows from
//     the one before it by the rules, see shard.CheckChange.
//
// It also records every client operation, for CheckLinearizable.
type Sim struct {
	cfg     Config
	name    string      // which cluster of a sharded Quorum this is, or ""
	tell    func(Event) // if set, gets every event too
	off     bool        // the whole cluster is shut down; see shutDown
	service service
	rng     *rand.Rand
	now     int
	clock   int64 // the latest history timestamp (see stamp)

	nodes      []*simNode // nodes[i] has ID i+1
	queue      []envelope // messages in flight
	due        []envelope // the ones that deliverDue works on; kept to save memory
	seq        uint64     // tie-breaker so equal delivery times keep send order
	nextTicket replica.Ticket
	part       *partition // the current network partition, if any

	clients    []*simClient
	opsStarted int
	history    []clientRecord

	events     []Event
	leaders    map[uint64]uint64        // term -> the node that won it
	grants     map[voteKey]uint64       // (voter, term) -> candidate it voted for
	received   map[voteKey][]uint64     // (candidate, term) -> voters whose grants arrived
	entries    map[entryKey]entryRecord // (index, term) -> history hash, for Log Matching
	committed  map[uint64]commitRecord  // term -> furthest commit made in it, for Leader Completeness
	appliedAt  map[uint64]appliedRecord // index -> what was applied there, for State Machine Safety
	snapshots  map[uint64]snapRecord    // index -> the state snapshots of it hold, for State Machine Safety
	states     map[uint64]snapRecord    // index -> the state after applying it, for State Machine Safety
	requests   map[requestKey]bool      // the clients' requests that have been applied
	lastReject map[uint64]rejectKey     // node -> its last recorded rejection, to skip repeats

	stats Stats
}

// Stats counts what happened during a run.
type Stats struct {
	Sent        int // messages handed to the network (node and client messages)
	Dropped     int // lost by the network on purpose
	Partitioned int // lost because a partition cut the link
	LostToCrash int // arrived at a node that was down
	Delivered   int // handed to a running node or client
	Elections   int // times a node became a candidate
	Crashes     int // all crashes, power cuts included
	PowerCuts   int
	Partitions  int
	Truncated   int // entries deleted from followers' logs because they conflicted
	Ops         int // client operations started
	OpsDone     int // ... answered
	OpsUnknown  int // ... given up on (outcome unknown)
	Retries     int // requests resent after a timeout
	Repeated    int // log entries with a request that an earlier entry had already carried out
	Configs     int // configurations the shard controller made
	Snapshots   int // snapshots nodes took of their own state
	Installs    int // snapshots nodes installed from a leader
	// SnapshotPowerCuts counts power cuts that hit while a node was saving
	// a snapshot, its own or the leader's.
	SnapshotPowerCuts int

	// These are about the data groups of a sharded Quorum (see Sharded).
	WrongGroup   int // requests that a group refused because it does not serve the key's shard
	LateRefusals int // ... when their turn in the log came: the shard was the group's own when they arrived
	Moves        int // shards that a new owner has got from the old one
	DataMoves    int // ... with something in them
	Recognised   int // retried requests that another group had carried out before the shard moved
	Retired      int // groups that were shut down for good after they had left
}

type simNode struct {
	id              uint64
	rep             anyReplica     // nil while crashed
	disk            disk           // survives crashes
	applied         []AppliedEntry // the state machine's view, after appliedBase; lost in a crash
	appliedBase     uint64         // the snapshot the state machine started from
	downUntil       int            // tick at which a crashed node restarts
	tickets         map[replica.Ticket]ticketInfo
	crashAfterReady string // if set, crash right after the next Ready, for this reason (mid-write crash)
}

// ticketInfo remembers which client request a replica ticket belongs to.
type ticketInfo struct {
	client int
	seq    uint64
	cmd    any
}

// AppliedEntry is one entry a node's state machine has applied.
type AppliedEntry struct {
	Index, Term uint64
	Data        string // the encoded command; empty for a leader's no-op
}

const forever = math.MaxInt

var errPowerCut = errors.New("power cut")

// New creates a simulator of one cluster. Zero fields in cfg get their
// defaults. For a run with Config.DataGroups, use NewSharded.
func New(cfg Config) (*Sim, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.DataGroups > 0 {
		return nil, errors.New("sim: New simulates one cluster; use NewSharded for data groups")
	}
	return newCluster(cfg, newService(cfg))
}

// newCluster creates a simulator of one cluster that replicates service.
// cfg must be complete.
func newCluster(cfg Config, service service) (*Sim, error) {
	s := &Sim{cfg: cfg, service: service, rng: rand.New(rand.NewPCG(uint64(cfg.Seed), 0x9E3779B97F4A7C15))}
	if err := s.newNodes(); err != nil {
		return nil, err
	}
	for i := range cfg.Clients {
		s.clients = append(s.clients, &simClient{idx: i, next: i})
	}
	return s, nil
}

// newNodes sets up nodes with empty disks. What the referee has written down
// about earlier ones does not concern them.
func (s *Sim) newNodes() error {
	s.leaders = make(map[uint64]uint64)
	s.grants = make(map[voteKey]uint64)
	s.received = make(map[voteKey][]uint64)
	s.entries = make(map[entryKey]entryRecord)
	s.committed = make(map[uint64]commitRecord)
	s.appliedAt = make(map[uint64]appliedRecord)
	s.snapshots = make(map[uint64]snapRecord)
	s.states = make(map[uint64]snapRecord)
	s.requests = make(map[requestKey]bool)
	s.lastReject = make(map[uint64]rejectKey)
	s.nodes = nil
	for i := range s.cfg.Nodes {
		sn := &simNode{id: uint64(i + 1)}
		if err := s.boot(sn); err != nil {
			return err
		}
		s.nodes = append(s.nodes, sn)
	}
	return nil
}

// shutDown stops the whole cluster for good. Its nodes do not come back, and
// their disks are thrown away. The cluster's clients do not know that.
func (s *Sim) shutDown(why string) {
	for _, sn := range s.nodes {
		sn.rep, sn.applied, sn.appliedBase, sn.tickets, sn.crashAfterReady = nil, nil, 0, nil, ""
	}
	s.queue = slices.DeleteFunc(s.queue, func(e envelope) bool { return e.raft != nil })
	s.off, s.part = true, nil
	s.record(Event{Kind: EvShutDown, Detail: why})
}

// startNew sets up a new cluster in the place of one that was shut down. It
// has the same addresses, but its nodes know nothing.
func (s *Sim) startNew() {
	s.off = false
	if err := s.newNodes(); err != nil {
		s.violation(Simulator, fmt.Sprintf("new nodes could not start: %v", err))
		return
	}
	s.record(Event{Kind: EvNewServers})
}

func newService(cfg Config) service {
	if cfg.Controller {
		return newControllerService(cfg.Groups, cfg.MaxJoin)
	}
	return kvService{keys: cfg.Keys}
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
	s.runClients()
	s.deliverDue()
	for _, sn := range s.nodes {
		if sn.rep == nil {
			continue
		}
		before := sn.rep.Status()
		sn.rep.Tick()
		s.afterStep(sn, before, nil)
	}
}

// calm reports whether the chaos has stopped (Config.CalmAt).
func (s *Sim) calm() bool { return s.cfg.CalmAt > 0 && s.now >= s.cfg.CalmAt }

// Leader returns the running leader with the highest term, if any. (A
// cut-off old leader may still think it leads an older term; the highest
// term wins.)
func (s *Sim) Leader() (id, term uint64, ok bool) {
	for _, sn := range s.nodes {
		if sn.rep == nil {
			continue
		}
		if st := sn.rep.Status(); st.Role == raft.Leader && st.Term > term {
			id, term, ok = sn.id, st.Term, true
		}
	}
	return id, term, ok
}

// Status returns the status of node id, and false if it is down.
func (s *Sim) Status(id uint64) (raft.Status, bool) {
	sn := s.nodes[id-1]
	if sn.rep == nil {
		return raft.Status{}, false
	}
	return sn.rep.Status(), true
}

// Log returns a copy of the log node id has saved to its disk: the entries
// after its snapshot.
func (s *Sim) Log(id uint64) []raft.Entry { return slices.Clone(s.nodes[id-1].disk.entries) }

// SnapshotIndex returns the last entry covered by node id's saved snapshot,
// or 0 if it has none.
func (s *Sim) SnapshotIndex(id uint64) uint64 { return s.nodes[id-1].disk.snap.Index }

// Applied returns the entries node id's state machine has applied since it
// last started from its snapshot (or from scratch).
func (s *Sim) Applied(id uint64) []AppliedEntry { return slices.Clone(s.nodes[id-1].applied) }

// Store returns node id's key-value store, or nil if the node is down or
// the cluster does not run the key-value store. (A data group has a store
// for every shard: see Group.)
func (s *Sim) Store(id uint64) *kv.Store {
	if rep, ok := s.nodes[id-1].rep.(kvReplica); ok {
		return rep.state
	}
	return nil
}

// Group returns the state of node id of a data group, or nil if the node is
// down or the cluster is not a data group.
func (s *Sim) Group(id uint64) *group.State {
	if rep, ok := s.nodes[id-1].rep.(groupReplica); ok {
		return rep.state
	}
	return nil
}

// StateHash returns the hash of node id's replicated state, or 0 if it is
// down. Nodes that applied the same commands have the same hash.
func (s *Sim) StateHash(id uint64) uint64 {
	if sn := s.nodes[id-1]; sn.rep != nil {
		return sn.rep.Hash()
	}
	return 0
}

// Converged reports whether every node is running, all logs are identical,
// every node has committed and applied its whole log, and all replicated
// states (session tables included) are identical.
func (s *Sim) Converged() bool {
	first := s.nodes[0]
	if first.rep == nil {
		return false
	}
	hash := first.rep.Hash()
	for _, sn := range s.nodes {
		if sn.rep == nil || sn.disk.lastIndex() != first.disk.lastIndex() {
			return false
		}
		if n := len(sn.disk.hashes); n > 0 && sn.disk.hashes[n-1] != first.disk.hashes[n-1] {
			return false
		}
		st := sn.rep.Status()
		applied := sn.appliedBase + uint64(len(sn.applied))
		if st.Commit != st.LastIndex || applied != st.Commit || sn.rep.Hash() != hash {
			return false
		}
	}
	return true
}

// Crash stops node id until Restart is called. Its saved state survives;
// everything else is lost.
func (s *Sim) Crash(id uint64) { s.crash(s.nodes[id-1], forever, "") }

// Restart boots a crashed node from its saved state.
func (s *Sim) Restart(id uint64) error {
	sn := s.nodes[id-1]
	if sn.rep != nil {
		return fmt.Errorf("sim: n%d is already running", id)
	}
	return s.restart(sn)
}

// Events returns everything notable that has happened so far.
func (s *Sim) Events() []Event { return slices.Clone(s.events) }

// EventLog returns the events as text, one per line.
func (s *Sim) EventLog() string { return eventLog(s.events) }

func eventLog(events []Event) string {
	var b strings.Builder
	for _, e := range events {
		b.WriteString(e.String())
		b.WriteByte('\n')
	}
	return b.String()
}

// Violations returns the safety violations seen so far. A correct Raft
// implementation never has any.
func (s *Sim) Violations() []Event { return violations(s.events) }

func violations(events []Event) []Event {
	var out []Event
	for _, e := range events {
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
	if s.off {
		return
	}
	for _, sn := range s.nodes {
		if sn.rep == nil && (sn.downUntil <= s.now || s.calm()) {
			if err := s.restart(sn); err != nil {
				s.violation(Simulator, fmt.Sprintf("n%d could not restart: %v", sn.id, err))
			}
		}
	}
	s.updatePartition()
	if s.calm() {
		return
	}
	if every := s.cfg.LeaderCrashEvery; every > 0 && s.now%every == 0 {
		if id, _, ok := s.Leader(); ok && s.downCount() < s.cfg.MaxDown {
			s.crash(s.nodes[id-1], s.downtime(), "")
		}
	}
	if s.cfg.CrashRate > 0 && s.rng.Float64() < s.cfg.CrashRate && s.downCount() < s.cfg.MaxDown {
		var up []*simNode
		for _, sn := range s.nodes {
			if sn.rep != nil {
				up = append(up, sn)
			}
		}
		if len(up) > 0 {
			s.crash(up[s.rng.IntN(len(up))], s.downtime(), "")
		}
	}
}

func (s *Sim) downtime() int {
	return s.cfg.MinDowntime + s.rng.IntN(s.cfg.MaxDowntime-s.cfg.MinDowntime+1)
}

func (s *Sim) downCount() int {
	n := 0
	for _, sn := range s.nodes {
		if sn.rep == nil {
			n++
		}
	}
	return n
}

// crash stops sn. Everything in memory is lost: the Raft node, the state
// machine, and the client requests it was working on. Its disk survives.
func (s *Sim) crash(sn *simNode, downtime int, why string) {
	if sn.rep == nil {
		return
	}
	sn.rep, sn.applied, sn.appliedBase, sn.tickets, sn.crashAfterReady = nil, nil, 0, nil, ""
	s.stats.Crashes++
	sn.downUntil = forever
	detail := why
	if downtime != forever {
		sn.downUntil = s.now + downtime
		detail += fmt.Sprintf(" (down for %d ticks)", downtime)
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
	snap := ""
	if i := sn.disk.snap.Index; i > 0 {
		snap = fmt.Sprintf("a snapshot of entries 1-%d, ", i)
	}
	s.record(Event{Kind: EvRestart, Node: sn.id, Term: hs.Term,
		Detail: fmt.Sprintf("term %d, %s, %s%d log entries, %d committed", hs.Term, vote, snap, len(sn.disk.entries), hs.Commit)})
	return nil
}

// boot creates a fresh replica from what sn has on disk. Its state starts
// from the snapshot and is rebuilt by re-applying the committed log after
// it.
func (s *Sim) boot(sn *simNode) error {
	peers := make([]uint64, s.cfg.Nodes)
	for i := range peers {
		peers[i] = uint64(i + 1)
	}
	rep, err := s.service.boot(replica.Config{
		Raft: raft.Config{
			ID:               sn.id,
			Peers:            peers,
			ElectionTick:     s.cfg.ElectionTick,
			HeartbeatTick:    s.cfg.HeartbeatTick,
			MaxEntriesPerMsg: s.cfg.MaxEntriesPerMsg,
			Rand:             rand.New(rand.NewPCG(s.rng.Uint64(), s.rng.Uint64())),
			KeepEntries:      s.cfg.KeepEntries,
			PreVote:          !s.cfg.NoPreVote,
			CheckQuorum:      !s.cfg.NoCheckQuorum,
			Snapshot:         sn.disk.snap,
			HardState:        sn.disk.hardState,
			Entries:          slices.Clone(sn.disk.entries),
		},
		Bugs:          s.cfg.Bugs,
		SnapshotEvery: s.cfg.SnapshotEvery,
		LogReads:      s.cfg.LogReads,
	})
	if err != nil {
		return fmt.Errorf("sim: boot n%d: %w", sn.id, err)
	}
	sn.rep, sn.applied, sn.appliedBase, sn.downUntil = rep, nil, sn.disk.snap.Index, 0
	sn.tickets = make(map[replica.Ticket]ticketInfo)
	return nil
}

// ---- handling Ready ----

// afterStep runs after every Tick, Step or Submit on a node. It records role
// changes, then lets the replica handle its Ready exactly as the server
// does, with the simulated disk and network.
func (s *Sim) afterStep(sn *simNode, before raft.Status, cause *raft.Message) {
	after := sn.rep.Status()
	s.recordRoleChange(sn, before, after, cause)

	io := &nodeIO{s: s, sn: sn, status: after, cause: cause}
	out, err := sn.rep.HandleReady(io, io)
	for _, r := range out.Responses {
		s.respond(sn, r)
	}
	if snap := out.Installed; !snap.IsEmpty() {
		sn.applied, sn.appliedBase = nil, snap.Index
		s.stats.Installs++
		s.record(Event{Kind: EvInstall, Node: sn.id, Term: after.Term, Peer: after.Lead, Last: snap.Index,
			Detail: fmt.Sprintf("%d bytes", len(snap.Data))})
	}
	for _, e := range out.Applied {
		s.apply(sn, e)
	}
	if snap := out.Taken; !snap.IsEmpty() {
		s.stats.Snapshots++
		s.record(Event{Kind: EvSnapshot, Node: sn.id, Term: after.Term, Last: snap.Index, What: s.service.stateName(),
			Detail: fmt.Sprintf("%d bytes; %d entries left in its saved log", len(snap.Data), len(sn.disk.entries))})
	}
	noteState := func() {
		if installed := !out.Installed.IsEmpty(); installed || len(out.Applied) > 0 {
			s.service.applied(s, sn, installed)
			s.checkState(sn)
		}
	}
	if err != nil {
		// What it applied before the disk failed counts: its answers are
		// already on their way to the clients.
		noteState()
		if errors.Is(err, errPowerCut) {
			s.stats.PowerCuts++
			s.record(Event{Kind: EvPowerCut, Node: sn.id, Term: after.Term,
				Detail: "whatever it had not finished saving is lost"})
		} else {
			s.violation(Simulator, fmt.Sprintf("n%d stopped: %v", sn.id, err))
		}
		s.crash(sn, s.downtime(), "")
		return
	}
	if after.Role == raft.Leader && after.Commit > before.Commit {
		s.recordCommit(sn, before.Commit, after)
	}
	noteState()
	if sn.crashAfterReady != "" {
		s.crash(sn, s.downtime(), sn.crashAfterReady)
	}
}

// nodeIO is one node's disk and network for one HandleReady.
type nodeIO struct {
	s      *Sim
	sn     *simNode
	status raft.Status
	cause  *raft.Message
}

// Save writes to the node's simulated disk. A power cut can hit while it
// saves: nothing of this save reaches the disk, and the node goes down.
func (io *nodeIO) Save(hs raft.HardState, entries []raft.Entry) error {
	s, sn := io.s, io.sn
	if hs.IsEmpty() && len(entries) == 0 {
		return nil
	}
	if s.cfg.PowerCutRate > 0 && !s.calm() && s.rng.Float64() < s.cfg.PowerCutRate {
		return errPowerCut
	}
	if !hs.IsEmpty() {
		sn.disk.hardState = hs
	}
	change := s.persist(sn, entries)
	s.recordLogChange(sn, io.status, change, io.cause)
	return nil
}

// SaveSnapshot writes a snapshot to the node's simulated disk. A power cut
// can hit before the snapshot is saved, or right after it is saved but
// before the rest of the node's state (as when a real node crashes between
// writing the snapshot file and the log): either way the node goes down.
func (io *nodeIO) SaveSnapshot(snap raft.Snapshot) error {
	s, sn := io.s, io.sn
	if s.cfg.PowerCutRate > 0 && !s.calm() && s.rng.Float64() < s.cfg.PowerCutRate {
		s.stats.SnapshotPowerCuts++
		if s.rng.IntN(2) == 0 {
			s.saveSnapshot(sn, snap)
		}
		return errPowerCut
	}
	s.saveSnapshot(sn, snap)
	return nil
}

// Send hands the node's messages to the simulated network.
func (io *nodeIO) Send(msgs []raft.Message) {
	for _, m := range msgs {
		switch {
		case m.Type == raft.MsgVoteResp:
			io.s.recordVote(m, io.status, io.cause)
		case m.Type == raft.MsgAppResp && !m.Success && m.ConflictIndex != 0:
			io.s.recordReject(m, io.cause)
		}
		io.s.send(envelope{raft: &m})
	}
}

// apply hands a committed entry to the node's state machine view and checks
// State Machine Safety. (The replica has already applied it to its state.)
func (s *Sim) apply(sn *simNode, e raft.Entry) {
	if want := sn.appliedBase + uint64(len(sn.applied)) + 1; e.Index != want {
		s.violation(StateMachineSafety, fmt.Sprintf("n%d applied entry %d, but the next entry to apply was %d", sn.id, e.Index, want))
	}
	sn.applied = append(sn.applied, AppliedEntry{Index: e.Index, Term: e.Term, Data: string(e.Data)})

	rec, seen := s.appliedAt[e.Index]
	if !seen {
		s.appliedAt[e.Index] = appliedRecord{term: e.Term, data: string(e.Data), node: sn.id}
		if client, seq := s.service.sender(e.Data); client != 0 {
			if k := (requestKey{client, seq}); s.requests[k] {
				s.stats.Repeated++
			} else {
				s.requests[k] = true
			}
		}
		s.service.committed(s, sn, e)
		return
	}
	if rec.term != e.Term || rec.data != string(e.Data) {
		s.violation(StateMachineSafety, fmt.Sprintf("n%d applied %s (term %d) at index %d, but n%d applied %s (term %d) there",
			sn.id, s.service.describeEntry(e.Data), e.Term, e.Index, rec.node, s.service.describeEntry([]byte(rec.data)), rec.term))
	}
}

func (s *Sim) violation(property, detail string) {
	s.record(Event{Kind: EvViolation, Property: property, Detail: detail})
}

func (s *Sim) record(e Event) {
	e.Tick, e.Cluster = s.now, s.name
	s.events = append(s.events, e)
	if s.tell != nil {
		s.tell(e)
	}
}
