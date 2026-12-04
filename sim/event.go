package sim

import (
	"fmt"
	"strings"
)

// EventKind says what happened in an Event.
type EventKind uint8

const (
	// EvCrash: a node crashed.
	EvCrash EventKind = iota + 1
	// EvRestart: a node restarted from its saved HardState.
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
)

// Event is one notable thing that happened during a run.
type Event struct {
	Tick   int
	Kind   EventKind
	Node   uint64   // the node the event is about
	Term   uint64   // the term it happened in
	Peer   uint64   // the other node involved, if any
	Voters []uint64 // EvLeader: who voted for the winner
	Detail string   // extra explanation, such as why a vote was refused
}

// String describes the event in plain English, prefixed with its tick.
func (e Event) String() string {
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
		s = "SAFETY VIOLATION: " + e.Detail
	default:
		s = fmt.Sprintf("event %d on n%d", e.Kind, e.Node)
	}
	return fmt.Sprintf("tick %4d  %s", e.Tick, s)
}

// nodeList formats IDs as "n1, n3 and n4".
func nodeList(ids []uint64) string {
	names := make([]string, len(ids))
	for i, id := range ids {
		names[i] = fmt.Sprintf("n%d", id)
	}
	switch len(names) {
	case 0:
		return "nobody"
	case 1:
		return names[0]
	default:
		return strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
	}
}
