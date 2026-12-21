// Package demo runs the simulated cluster behind the browser demo.
//
// A Session is an ordinary sim.Sim (the real raft, replica and kv code on a
// simulated network, disk and clock) plus the controls a visitor has: kill
// and restart nodes, split and heal the network, put and get a key. State
// describes everything the page draws. The package knows nothing about
// browsers, so it is tested like any other Go code; cmd/quorum-wasm exposes
// it to JavaScript.
package demo

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/gopal089/quorum/checker"
	"github.com/gopal089/quorum/raft"
	"github.com/gopal089/quorum/sim"
)

// TicksPerSecond is the speed the page runs the simulation at. The times in
// newConfig are chosen for it: messages take about 0.2 to 0.35 seconds,
// slow enough to follow by eye.
const TicksPerSecond = 20

// DefaultSeed is the run every visitor starts with. Its first leader is
// elected within a few seconds, without a split vote.
const DefaultSeed = 6

const (
	nodes = 5
	// logWindow is how many of the latest log positions State reports.
	logWindow = 24
	// maxInput bounds the visitor's keys and values, in bytes.
	maxInput = 64
)

// newConfig is the cluster the page shows: the settings a real server uses
// (PreVote, CheckQuorum, ReadIndex reads, snapshots), slowed down. Nothing
// fails by itself; the visitor causes every failure.
func newConfig(seed int64) sim.Config {
	return sim.Config{
		Seed:          seed,
		Nodes:         nodes,
		HeartbeatTick: 20,
		ElectionTick:  45,
		MinDelay:      4,
		MaxDelay:      7,
		// Two background clients keep the cluster busy.
		Clients:        2,
		OpRate:         0.03,
		RequestTimeout: 60,
		// Clients never give up: an operation stays "waiting" until the
		// cluster can answer it.
		GiveUpAfter:   1 << 40,
		SnapshotEvery: 20,
		KeepEntries:   10,
	}
}

// Session is one visitor's cluster. It is not safe for concurrent use.
type Session struct {
	sim     *sim.Sim
	visitor int // the visitor's client number

	group      []uint64 // the smaller side of the current partition, or nil
	down       []uint64 // crashed nodes, the longest down first
	eventsSeen int
	op         *VisitorOp
	opHistory  int // the visitor operation's index in the history
}

// New starts a cluster. The same seed and the same actions at the same
// ticks always give the same run.
func New(seed int64) (*Session, error) { return newSession(newConfig(seed)) }

func newSession(cfg sim.Config) (*Session, error) {
	s, err := sim.New(cfg)
	if err != nil {
		return nil, fmt.Errorf("demo: %w", err)
	}
	return &Session{sim: s, visitor: s.AddClient()}, nil
}

// Step advances the cluster by one tick.
func (s *Session) Step() { s.sim.Step() }

// ---- the visitor's controls ----

// KillLeader crashes the current leader.
func (s *Session) KillLeader() error {
	id, _, ok := s.sim.Leader()
	if !ok {
		return errors.New("there is no leader right now")
	}
	return s.Kill(id)
}

// Kill crashes a node: it loses everything but what it saved to disk.
func (s *Session) Kill(id uint64) error {
	if err := checkID(id); err != nil {
		return err
	}
	if _, up := s.sim.Status(id); !up {
		return fmt.Errorf("n%d is already down", id)
	}
	s.sim.Crash(id)
	s.down = append(s.down, id)
	return nil
}

// Restart boots a crashed node from its disk. With id 0 it picks the node
// that has been down the longest.
func (s *Session) Restart(id uint64) error {
	if id == 0 {
		if len(s.down) == 0 {
			return errors.New("every node is already running")
		}
		id = s.down[0]
	}
	if err := checkID(id); err != nil {
		return err
	}
	if err := s.sim.Restart(id); err != nil {
		return err
	}
	s.down = slices.DeleteFunc(s.down, func(d uint64) bool { return d == id })
	return nil
}

// Cut splits the network so that the leader and one neighbour are cut off
// from the other three nodes: the old leader keeps running, but without a
// majority.
func (s *Session) Cut() error {
	if s.group != nil {
		return errors.New("the network is already cut")
	}
	id, _, ok := s.sim.Leader()
	if !ok {
		id = 1
	}
	// The next node around the circle, so one straight line on the page
	// separates the two groups. Prefer a neighbour that is running.
	next, prev := id%nodes+1, (id+nodes-2)%nodes+1
	other := next
	if _, up := s.sim.Status(next); !up {
		if _, up := s.sim.Status(prev); up {
			other = prev
		}
	}
	group := []uint64{id, other}
	if err := s.sim.Split(group); err != nil {
		return err
	}
	slices.Sort(group)
	s.group = group
	return nil
}

// Heal reconnects the two sides of the network.
func (s *Session) Heal() error {
	if s.group == nil {
		return errors.New("the network is not cut")
	}
	s.sim.Heal()
	s.group = nil
	return nil
}

// Put sends a write from the visitor's client.
func (s *Session) Put(key, value string) error { return s.start(checker.Put, key, value) }

// Get sends a read from the visitor's client.
func (s *Session) Get(key string) error { return s.start(checker.Get, key, "") }

func (s *Session) start(kind checker.Kind, key, value string) error {
	switch {
	case key == "":
		return errors.New("type a key first")
	case len(key) > maxInput || len(value) > maxInput:
		return fmt.Errorf("keys and values can be at most %d bytes here", maxInput)
	}
	if err := s.sim.StartOp(s.visitor, kind, key, value); err != nil {
		if errors.Is(err, sim.ErrClientBusy) {
			return errors.New("your previous request is still waiting for an answer")
		}
		return err
	}
	s.opHistory = len(s.sim.History()) - 1
	s.op = &VisitorOp{Kind: kind.String(), Key: key, Value: value, Started: s.sim.Now()}
	return nil
}

func checkID(id uint64) error {
	if id < 1 || id > nodes {
		return fmt.Errorf("there is no node %d", id)
	}
	return nil
}

// ---- the linearizability check ----

// CheckResult is the outcome of checking every client operation so far.
type CheckResult struct {
	Pass       bool     `json:"pass"`
	Operations int      `json:"operations"` // answered operations covered by the check
	Waiting    int      `json:"waiting"`    // operations still without an answer
	BadKeys    []string `json:"badKeys"`
	// Violations counts broken Raft safety rules seen by the simulator's
	// referee. It is always 0 unless there is a bug.
	Violations int `json:"violations"`
}

// Check runs Porcupine on everything every client has seen so far, exactly
// as the test suite does.
func (s *Session) Check() CheckResult {
	history := s.sim.History()
	r := checker.Check(history, 0)
	out := CheckResult{Pass: r.Linearizable, BadKeys: r.BadKeys, Violations: len(s.sim.Violations())}
	for _, op := range history {
		if op.Unknown {
			out.Waiting++
		} else {
			out.Operations++
		}
	}
	return out
}

// ---- what the page draws ----

// State is a picture of the cluster at one tick.
type State struct {
	Tick     int        `json:"tick"`
	Leader   uint64     `json:"leader"` // the leader with the newest term, or 0
	Headline string     `json:"headline"`
	Detail   string     `json:"detail"`
	Cut      []uint64   `json:"cut"` // the smaller side of a partition, or null
	Nodes    []Node     `json:"nodes"`
	Messages []Message  `json:"messages"`
	Events   []Event    `json:"events"` // since the previous State
	OpsDone  int        `json:"opsDone"`
	Op       *VisitorOp `json:"op"` // the visitor's latest request, or null
	// LogFirst is the log index of the first column of every Node.Log.
	LogFirst uint64 `json:"logFirst"`
}

// Node is one server.
type Node struct {
	ID       uint64 `json:"id"`
	Up       bool   `json:"up"`
	Role     string `json:"role"`
	Term     uint64 `json:"term"`
	Commit   uint64 `json:"commit"`
	Last     uint64 `json:"last"`
	Snapshot uint64 `json:"snapshot"` // last entry covered by its snapshot
	Log      []Cell `json:"log"`      // from State.LogFirst up to Last
}

// Cell is one log position on one node.
type Cell struct {
	Index     uint64 `json:"index"`
	Term      uint64 `json:"term"`     // 0 if Snapshot
	Snapshot  bool   `json:"snapshot"` // replaced by the node's snapshot
	Committed bool   `json:"committed"`
	Command   string `json:"command"`
}

// Message is a message in flight. From and To are node IDs, 0 for clients.
type Message struct {
	Seq     uint64 `json:"seq"`
	Kind    string `json:"kind"` // heartbeat, entries, ack, vote-request, vote-yes, vote-no, snapshot, request, response
	From    uint64 `json:"from"`
	To      uint64 `json:"to"`
	Term    uint64 `json:"term"`
	Sent    int    `json:"sent"`
	At      int    `json:"at"`
	Entries int    `json:"entries"`
	Mine    bool   `json:"mine"`    // the visitor's own request or its answer
	Blocked bool   `json:"blocked"` // the partition will stop it
}

// Event is a line of the event log.
type Event struct {
	Tick int    `json:"tick"`
	Kind string `json:"kind"` // election, leader, fault, client, mine, detail, violation
	Text string `json:"text"`
}

// VisitorOp is the visitor's latest request.
type VisitorOp struct {
	Kind    string `json:"kind"` // put or get
	Key     string `json:"key"`
	Value   string `json:"value"`
	Started int    `json:"started"`
	Done    bool   `json:"done"`
	Found   bool   `json:"found"`
	Output  string `json:"output"`
}

// State describes the cluster now, and the events since the last call.
func (s *Session) State() State {
	st := State{
		Tick:     s.sim.Now(),
		Cut:      s.group,
		OpsDone:  s.sim.Stats().OpsDone,
		Op:       s.visitorOp(),
		Messages: s.messages(),
		Events:   s.newEvents(),
	}
	st.Leader, _, _ = s.sim.Leader()
	st.Nodes, st.LogFirst = s.nodes()
	st.Headline, st.Detail = s.headline(st)
	return st
}

func (s *Session) visitorOp() *VisitorOp {
	if s.op == nil {
		return nil
	}
	if !s.op.Done {
		if h := s.sim.History()[s.opHistory]; !h.Unknown {
			s.op.Done, s.op.Found, s.op.Output = true, h.Found, h.Output
		}
	}
	op := *s.op
	return &op
}

func (s *Session) nodes() ([]Node, uint64) {
	out := make([]Node, nodes)
	var last uint64
	for i := range out {
		id := uint64(i + 1)
		n := Node{ID: id, Role: "down", Snapshot: s.sim.SnapshotIndex(id)}
		hs := s.sim.HardState(id)
		n.Term, n.Commit = hs.Term, hs.Commit
		n.Last = n.Snapshot + uint64(len(s.sim.Log(id)))
		if st, up := s.sim.Status(id); up {
			n.Up, n.Role, n.Term, n.Commit = true, st.Role.String(), st.Term, st.Commit
		}
		last = max(last, n.Last)
		out[i] = n
	}
	first := uint64(1)
	if last > logWindow {
		first = last - logWindow + 1
	}
	for i := range out {
		out[i].Log = s.cells(out[i], first)
	}
	return out, first
}

func (s *Session) cells(n Node, first uint64) []Cell {
	cells := []Cell{}
	log := s.sim.Log(n.ID)
	for i := first; i <= n.Last; i++ {
		c := Cell{Index: i, Committed: i <= n.Commit}
		if i <= n.Snapshot {
			c.Snapshot, c.Committed = true, true
		} else {
			e := log[i-n.Snapshot-1]
			c.Term, c.Command = e.Term, sim.DescribeEntry(e.Data)
		}
		cells = append(cells, c)
	}
	return cells
}

func (s *Session) messages() []Message {
	out := []Message{}
	for _, f := range s.sim.InFlight() {
		m := Message{Seq: f.Seq, From: f.From, To: f.To, Sent: f.Sent, At: f.At}
		switch {
		case f.IsRaft:
			m.Kind, m.Term, m.Entries = messageKind(f.Raft), f.Raft.Term, len(f.Raft.Entries)
			m.Blocked = !s.sim.Reachable(f.From, f.To)
		case f.IsResponse:
			m.Kind, m.Mine = "response", f.Client == s.visitor
		default:
			m.Kind, m.Mine = "request", f.Client == s.visitor
		}
		out = append(out, m)
	}
	return out
}

func messageKind(m raft.Message) string {
	switch m.Type {
	case raft.MsgVote, raft.MsgPreVote:
		return "vote-request"
	case raft.MsgVoteResp, raft.MsgPreVoteResp:
		if m.VoteGranted {
			return "vote-yes"
		}
		return "vote-no"
	case raft.MsgSnap:
		return "snapshot"
	case raft.MsgApp:
		if len(m.Entries) > 0 {
			return "entries"
		}
		return "heartbeat"
	default:
		return "ack"
	}
}

func (s *Session) newEvents() []Event {
	events := s.sim.EventsSince(s.eventsSeen)
	s.eventsSeen += len(events)
	out := []Event{}
	for _, e := range events {
		out = append(out, Event{Tick: e.Tick, Kind: s.eventKind(e), Text: s.eventText(e)})
	}
	return out
}

// eventText is the simulator's description, with the visitor's client
// called "your client" and a capital first letter
// unless it is a node's name.
func (s *Session) eventText(e sim.Event) string {
	me := fmt.Sprintf("c%d", s.visitor)
	text := strings.NewReplacer("client "+me+" ", "your client ", me+"'s ", "your ").Replace(e.Text())
	if text[0] == 'n' {
		return text // it starts with a node's name, such as n1
	}
	return strings.ToUpper(text[:1]) + text[1:]
}

// eventKind groups events for the page, which shows "client" and
// "detail" events only on request.
func (s *Session) eventKind(e sim.Event) string {
	switch e.Kind {
	case sim.EvViolation:
		return "violation"
	case sim.EvLeader:
		return "leader"
	case sim.EvCampaign, sim.EvVote, sim.EvVoteRefused, sim.EvStepDown:
		return "election"
	case sim.EvCrash, sim.EvRestart, sim.EvPartition, sim.EvHeal, sim.EvInstall, sim.EvTruncate:
		return "fault"
	case sim.EvClientStart, sim.EvClientDone:
		if e.Client == s.visitor {
			return "mine"
		}
		return "client"
	default:
		return "detail"
	}
}

// headline says in plain English what the cluster is doing.
func (s *Session) headline(st State) (headline, detail string) {
	const majority = nodes/2 + 1
	// best is the most running nodes that can reach each other.
	best, up := 0, 0
	var small, big int
	for _, n := range st.Nodes {
		if !n.Up {
			continue
		}
		up++
		if slices.Contains(s.group, n.ID) {
			small++
		} else {
			big++
		}
	}
	best = max(small, big)

	if st.Leader != 0 {
		peers := big
		if slices.Contains(s.group, st.Leader) {
			peers = small
		}
		if peers < majority {
			return fmt.Sprintf("n%d still leads, but can't reach a majority", st.Leader),
				fmt.Sprintf("It reaches %d of 5 nodes and needs 3, so it can't commit anything. It will soon step down.", peers)
		}
		leads := fmt.Sprintf("n%d is the leader", st.Leader)
		switch {
		case s.group != nil:
			return leads,
				"The side with three nodes keeps working. The other side can't commit anything until you heal the network."
		case up < nodes:
			return leads,
				fmt.Sprintf("%d of 5 nodes are running. That is still a majority, so reads and writes keep working.", up)
		default:
			return leads,
				"It copies every write to the others, and answers once a majority has saved it."
		}
	}
	if best < majority {
		return "No majority, so the cluster waits",
			fmt.Sprintf("At most %d nodes can reach each other and 3 are needed. Raft would rather stop than give a wrong answer.", best)
	}
	for _, n := range st.Nodes {
		if n.Role == raft.PreCandidate.String() || n.Role == raft.Candidate.String() {
			return "Voting for a new leader",
				fmt.Sprintf("n%d heard no leader for a while, so it is asking the others for their votes.", n.ID)
		}
	}
	return "No leader right now", "Each node waits a random time. The first to run out of patience asks for votes."
}
