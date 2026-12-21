package sim

import (
	"fmt"
	"strings"

	"github.com/gopal089/quorum/kv"
)

// EventKind says what happened in an Event.
type EventKind uint8

const (
	// EvCrash: a node crashed.
	EvCrash EventKind = iota + 1
	// EvRestart: a node restarted from its saved HardState and log.
	EvRestart
	// EvCampaign: a node's election timer ran out and it became a candidate.
	EvCampaign
	// EvVote: a node granted its vote to a candidate (Peer).
	EvVote
	// EvVoteRefused: a node refused to vote for a candidate (Peer).
	EvVoteRefused
	// EvLeader: a candidate won an election.
	EvLeader
	// EvStepDown: a leader or candidate went back to being a follower.
	EvStepDown
	// EvViolation: a safety property was broken. This is always a bug.
	EvViolation
	// EvPropose: a leader added a client's command to its log at First.
	EvPropose
	// EvNoop: a new leader added its start-of-term no-op entry at First.
	EvNoop
	// EvStore: a follower saved entries First..Last sent by leader Peer.
	EvStore
	// EvReject: a follower rejected AppendEntries from leader Peer because
	// its log does not match at First.
	EvReject
	// EvTruncate: a follower deleted entries First..Last that conflicted
	// with leader Peer's log.
	EvTruncate
	// EvCommit: leader Node advanced its commit index over First..Last.
	EvCommit
	// EvPowerCut: a power cut hit Node while it was saving.
	EvPowerCut
	// EvPartition: the network split as described in Detail.
	EvPartition
	// EvHeal: a partition ended.
	EvHeal
	// EvClientStart: client Client started an operation (Detail).
	EvClientStart
	// EvClientRetry: client Client heard nothing and sent its request again.
	EvClientRetry
	// EvClientRedirect: node Node told client Client to try another node.
	EvClientRedirect
	// EvClientDone: client Client got its answer.
	EvClientDone
	// EvClientGaveUp: client Client gave up; the outcome is unknown.
	EvClientGaveUp
	// EvSnapshot: a node saved a snapshot of its key-value store as of
	// entry Last and dropped the log entries it covers.
	EvSnapshot
	// EvInstall: a node replaced its state with leader Peer's snapshot of
	// entries 1..Last.
	EvInstall
)

// The safety properties the simulator checks (Raft paper, Figure 3), plus
// Simulator for internal errors that should never happen. Linearizability
// is checked separately, on the recorded history (see package checker).
const (
	ElectionSafety     = "Election Safety"
	LogMatching        = "Log Matching"
	LeaderCompleteness = "Leader Completeness"
	StateMachineSafety = "State Machine Safety"
	Simulator          = "Simulator"
)

// Event is one notable thing that happened during a run.
type Event struct {
	Tick   int
	Kind   EventKind
	Node   uint64   // the node the event is about
	Term   uint64   // the term it happened in
	Peer   uint64   // the other node involved, if any
	Voters []uint64 // EvLeader: who voted for the winner
	First  uint64   // log events: first entry index involved
	Last   uint64   // log events: last entry index involved
	Client int      // client events: the client, from 1
	Detail string   // extra explanation, such as why a vote was refused
	// Property is the safety property an EvViolation breaks, such as
	// LogMatching.
	Property string
}

// String describes the event in plain English, prefixed with its tick.
func (e Event) String() string { return fmt.Sprintf("tick %4d  %s", e.Tick, e.Text()) }

// Text describes the event in plain English.
func (e Event) Text() string {
	var s string
	switch e.Kind {
	case EvCrash:
		s = fmt.Sprintf("n%d crashes%s", e.Node, e.Detail)
	case EvRestart:
		s = fmt.Sprintf("n%d restarts from its saved state (%s)", e.Node, e.Detail)
	case EvCampaign:
		s = fmt.Sprintf("n%d heard no leader before its timer ran out. It becomes a candidate for term %d, votes for itself and asks the others for votes",
			e.Node, e.Term)
	case EvVote:
		s = fmt.Sprintf("n%d votes for n%d in term %d", e.Node, e.Peer, e.Term)
	case EvVoteRefused:
		s = fmt.Sprintf("n%d refuses to vote for n%d in term %d: %s", e.Node, e.Peer, e.Term, e.Detail)
	case EvLeader:
		s = fmt.Sprintf("n%d wins term %d with votes from %s and becomes LEADER", e.Node, e.Term, nodeList(e.Voters))
	case EvStepDown:
		s = fmt.Sprintf("n%d steps down to follower: %s", e.Node, e.Detail)
	case EvViolation:
		s = fmt.Sprintf("SAFETY VIOLATION (%s): %s", e.Property, e.Detail)
	case EvPropose:
		s = fmt.Sprintf("n%d adds %s to its log as entry %d (term %d)", e.Node, e.Detail, e.First, e.Term)
	case EvNoop:
		s = fmt.Sprintf("n%d adds a no-op as entry %d (term %d), so it has an entry from its own term to commit",
			e.Node, e.First, e.Term)
	case EvStore:
		s = fmt.Sprintf("n%d saves %s from leader n%d", e.Node, entryRange(e.First, e.Last), e.Peer)
	case EvReject:
		s = fmt.Sprintf("n%d rejects leader n%d's entries: %s", e.Node, e.Peer, e.Detail)
	case EvTruncate:
		s = fmt.Sprintf("n%d deletes its %s (%s): %s with leader n%d's log",
			e.Node, entryRange(e.First, e.Last), e.Detail, pick(e.First == e.Last, "it conflicts", "they conflict"), e.Peer)
	case EvCommit:
		s = fmt.Sprintf("n%d COMMITS %s: %s", e.Node, entryRange(e.First, e.Last), e.Detail)
	case EvPowerCut:
		s = fmt.Sprintf("POWER CUT at n%d while it was saving: %s", e.Node, e.Detail)
	case EvPartition:
		s = "NETWORK PARTITION: " + e.Detail
	case EvHeal:
		s = "the network is whole again"
	case EvClientStart:
		s = fmt.Sprintf("client c%d sends %s to n%d", e.Client, e.Detail, e.Node)
	case EvClientRetry:
		s = fmt.Sprintf("client c%d %s", e.Client, e.Detail)
	case EvClientRedirect:
		s = fmt.Sprintf("n%d is not the leader and tells client c%d %s", e.Node, e.Client, e.Detail)
	case EvClientDone:
		s = fmt.Sprintf("client c%d gets its answer: %s", e.Client, e.Detail)
	case EvClientGaveUp:
		s = fmt.Sprintf("client c%d gives up on %s: the outcome is unknown", e.Client, e.Detail)
	case EvSnapshot:
		s = fmt.Sprintf("n%d saves a SNAPSHOT of its key-value store as of entry %d and deletes the log entries it covers (%s)",
			e.Node, e.Last, e.Detail)
	case EvInstall:
		s = fmt.Sprintf("n%d is missing entries leader n%d has already deleted, so it INSTALLS n%d's snapshot of entries 1-%d (%s)",
			e.Node, e.Peer, e.Peer, e.Last, e.Detail)
	default:
		s = fmt.Sprintf("event %d on n%d", e.Kind, e.Node)
	}
	return s
}

// entryRange formats "entry 5" or "entries 5-7".
func entryRange(first, last uint64) string {
	if first == last {
		return fmt.Sprintf("entry %d", first)
	}
	return fmt.Sprintf("entries %d-%d", first, last)
}

// nodeList formats IDs as "n1, n3 and n4".
func nodeList(ids []uint64) string {
	names := make([]string, len(ids))
	for i, id := range ids {
		names[i] = fmt.Sprintf("n%d", id)
	}
	return joinAnd(names)
}

// joinAnd joins items as "a, b and c".
func joinAnd(items []string) string {
	switch len(items) {
	case 0:
		return "nobody"
	case 1:
		return items[0]
	default:
		return strings.Join(items[:len(items)-1], ", ") + " and " + items[len(items)-1]
	}
}

// pick returns a if cond is true, else b.
func pick(cond bool, a, b string) string {
	if cond {
		return a
	}
	return b
}

// DescribeEntry names a log entry's command for the story, such as
// `c2's put(k1, "2.5;")`, or "a no-op".
func DescribeEntry(data []byte) string {
	if len(data) == 0 {
		return "a no-op"
	}
	var cmd kv.Command
	if err := cmd.UnmarshalBinary(data); err != nil {
		return fmt.Sprintf("%q", data)
	}
	who := ""
	if cmd.ClientID != 0 {
		who = fmt.Sprintf("c%d's ", cmd.ClientID)
	}
	return who + describeCommand(cmd)
}

// describeCommand writes a command like put(k1, "2.5;") or get(k1).
func describeCommand(cmd kv.Command) string {
	op := strings.ToLower(cmd.Op.String())
	switch cmd.Op {
	case kv.OpPut, kv.OpAppend:
		return fmt.Sprintf("%s(%s, %q)", op, cmd.Key, cmd.Value)
	default:
		return fmt.Sprintf("%s(%s)", op, cmd.Key)
	}
}
