package transport

import (
	"fmt"

	"github.com/gopal089/quorum/proto/raftpb"
	"github.com/gopal089/quorum/raft"
)

// toPB converts a raft.Message to its protobuf form.
func toPB(m raft.Message) *raftpb.Message {
	pm := &raftpb.Message{
		Type:          raftpb.MessageType(m.Type),
		From:          m.From,
		To:            m.To,
		Term:          m.Term,
		LastLogIndex:  m.LastLogIndex,
		LastLogTerm:   m.LastLogTerm,
		PrevLogIndex:  m.PrevLogIndex,
		PrevLogTerm:   m.PrevLogTerm,
		LeaderCommit:  m.LeaderCommit,
		VoteGranted:   m.VoteGranted,
		Success:       m.Success,
		Index:         m.Index,
		ConflictTerm:  m.ConflictTerm,
		ConflictIndex: m.ConflictIndex,
		Context:       m.Context,
	}
	if !m.Snapshot.IsEmpty() {
		pm.Snapshot = &raftpb.Snapshot{Index: m.Snapshot.Index, Term: m.Snapshot.Term, Data: m.Snapshot.Data}
	}
	if len(m.Entries) > 0 {
		pm.Entries = make([]*raftpb.Entry, len(m.Entries))
		for i, e := range m.Entries {
			pm.Entries[i] = &raftpb.Entry{Index: e.Index, Term: e.Term, Data: e.Data}
		}
	}
	return pm
}

// fromPB converts a protobuf message back to a raft.Message. It rejects
// message types raft does not know.
func fromPB(pm *raftpb.Message) (raft.Message, error) {
	t := raft.MessageType(pm.GetType())
	switch t {
	case raft.MsgVote, raft.MsgVoteResp, raft.MsgApp, raft.MsgAppResp, raft.MsgSnap, raft.MsgPreVote, raft.MsgPreVoteResp:
	default:
		return raft.Message{}, fmt.Errorf("transport: unknown message type %d", pm.GetType())
	}
	m := raft.Message{
		Type:          t,
		From:          pm.GetFrom(),
		To:            pm.GetTo(),
		Term:          pm.GetTerm(),
		LastLogIndex:  pm.GetLastLogIndex(),
		LastLogTerm:   pm.GetLastLogTerm(),
		PrevLogIndex:  pm.GetPrevLogIndex(),
		PrevLogTerm:   pm.GetPrevLogTerm(),
		LeaderCommit:  pm.GetLeaderCommit(),
		VoteGranted:   pm.GetVoteGranted(),
		Success:       pm.GetSuccess(),
		Index:         pm.GetIndex(),
		ConflictTerm:  pm.GetConflictTerm(),
		ConflictIndex: pm.GetConflictIndex(),
		Context:       pm.GetContext(),
	}
	if ps := pm.GetSnapshot(); ps != nil {
		m.Snapshot = raft.Snapshot{Index: ps.GetIndex(), Term: ps.GetTerm(), Data: ps.GetData()}
	}
	if es := pm.GetEntries(); len(es) > 0 {
		m.Entries = make([]raft.Entry, len(es))
		for i, e := range es {
			m.Entries[i] = raft.Entry{Index: e.GetIndex(), Term: e.GetTerm(), Data: e.GetData()}
			if len(m.Entries[i].Data) == 0 {
				m.Entries[i].Data = nil // a no-op; keep it nil like raft makes it
			}
		}
	}
	return m, nil
}
