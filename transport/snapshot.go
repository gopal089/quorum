package transport

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gopal089/quorum/proto/raftpb"
	"github.com/gopal089/quorum/raft"
)

// Defaults for the snapshot settings in Config.
const (
	DefaultSnapshotChunkBytes = 1 << 20 // 1 MiB
	DefaultSnapshotTimeout    = time.Minute
	DefaultMaxSnapshotBytes   = 1 << 30 // 1 GiB
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// errBadSnapshotStream is returned (wrapped) for a snapshot stream that
// does not add up: chunks out of order, too much data, or a checksum that
// does not match.
var errBadSnapshotStream = errors.New("transport: bad snapshot stream")

// splitSnapshot cuts an InstallSnapshot message into chunks of at most
// chunkBytes bytes of data each. The first chunk carries the message
// without its data; the last one is marked done and carries the checksum.
// A snapshot with no data is a single chunk.
func splitSnapshot(m raft.Message, chunkBytes int) []*raftpb.SnapshotChunk {
	data := m.Snapshot.Data
	head := m
	head.Snapshot.Data = nil
	var chunks []*raftpb.SnapshotChunk
	for off := 0; ; off += chunkBytes {
		end := min(off+chunkBytes, len(data))
		c := &raftpb.SnapshotChunk{Offset: uint64(off), Data: data[off:end]}
		if off == 0 {
			c.Message = toPB(head)
		}
		if end == len(data) {
			c.Done, c.Checksum = true, crc32.Checksum(data, castagnoli)
			return append(chunks, c)
		}
		chunks = append(chunks, c)
	}
}

// snapshotAssembler puts an InstallSnapshot message back together from its
// chunks (Figure 13, receiver rules 2-5: the first chunk starts a new
// snapshot, every chunk's data goes at its offset, and the last one ends
// it), checking each step.
type snapshotAssembler struct {
	maxBytes int
	msg      *raft.Message
	data     []byte
	done     bool
}

// add takes the next chunk.
func (a *snapshotAssembler) add(c *raftpb.SnapshotChunk) error {
	switch {
	case a.done:
		return fmt.Errorf("%w: chunk after the last one", errBadSnapshotStream)
	case a.msg == nil && c.GetMessage() == nil:
		return fmt.Errorf("%w: the first chunk has no message", errBadSnapshotStream)
	case a.msg != nil && c.GetMessage() != nil:
		return fmt.Errorf("%w: a second message in one stream", errBadSnapshotStream)
	case c.GetOffset() != uint64(len(a.data)):
		return fmt.Errorf("%w: chunk at offset %d, expected %d", errBadSnapshotStream, c.GetOffset(), len(a.data))
	case len(a.data)+len(c.GetData()) > a.maxBytes:
		return fmt.Errorf("%w: snapshot is larger than %d bytes", errBadSnapshotStream, a.maxBytes)
	}
	if a.msg == nil {
		m, err := fromPB(c.GetMessage())
		if err != nil {
			return err
		}
		if m.Type != raft.MsgSnap {
			return fmt.Errorf("%w: stream carries a %v, not an InstallSnapshot", errBadSnapshotStream, m.Type)
		}
		a.msg = &m
	}
	a.data = append(a.data, c.GetData()...)
	if c.GetDone() {
		if sum := crc32.Checksum(a.data, castagnoli); sum != c.GetChecksum() {
			return fmt.Errorf("%w: checksum %08x, the sender's is %08x", errBadSnapshotStream, sum, c.GetChecksum())
		}
		a.done = true
	}
	return nil
}

// message returns the whole message once the last chunk has arrived.
func (a *snapshotAssembler) message() (raft.Message, error) {
	if !a.done {
		return raft.Message{}, fmt.Errorf("%w: the stream ended before the last chunk", errBadSnapshotStream)
	}
	m := *a.msg
	m.Snapshot.Data = a.data
	if len(m.Snapshot.Data) == 0 {
		m.Snapshot.Data = nil
	}
	return m, nil
}

// SendSnapshot receives one InstallSnapshot message, chunk by chunk, and
// hands it to the node once it is complete and its checksum matches.
func (s *raftService) SendSnapshot(stream grpc.ClientStreamingServer[raftpb.SnapshotChunk, raftpb.Ack]) error {
	a := snapshotAssembler{maxBytes: s.t.maxSnapshot}
	for {
		c, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if err := a.add(c); err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}
	}
	m, err := a.message()
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if m.To != s.t.id {
		return status.Errorf(codes.InvalidArgument, "message for n%d sent to n%d", m.To, s.t.id)
	}
	if err := s.t.deliver(stream.Context(), m); err != nil {
		return status.Error(codes.Unavailable, err.Error())
	}
	return stream.SendAndClose(&raftpb.Ack{})
}

// enqueueSnapshot queues an InstallSnapshot message for the peer's snapshot
// sender. If one is already waiting, the new one is dropped: Raft sends the
// snapshot again if it never arrives.
func (p *peer) enqueueSnapshot(m raft.Message) {
	select {
	case p.snapc <- m:
	default:
		p.dropped.Add(1)
	}
}

// runSnapshots streams queued snapshots to the peer, one at a time, until
// ctx is canceled. It runs beside run, so heartbeats keep flowing while a
// big snapshot is on its way.
func (p *peer) runSnapshots(ctx context.Context) {
	for {
		select {
		case m := <-p.snapc:
			if err := p.sendSnapshot(ctx, m); err != nil {
				if ctx.Err() != nil {
					return
				}
				p.failed.Add(1)
				p.log.Warn("could not send a snapshot; raft will send it again", "index", m.Snapshot.Index, "err", err)
				continue
			}
			p.sent.Add(1)
			p.snapshots.Add(1)
		case <-ctx.Done():
			return
		}
	}
}

// sendSnapshot streams one InstallSnapshot message in chunks.
func (p *peer) sendSnapshot(ctx context.Context, m raft.Message) error {
	ctx, cancel := context.WithTimeout(ctx, p.snapTimeout)
	defer cancel()
	stream, err := p.client.SendSnapshot(ctx)
	if err != nil {
		return fmt.Errorf("open snapshot stream: %w", err)
	}
	for _, c := range splitSnapshot(m, p.chunkBytes) {
		if err := stream.Send(c); err != nil {
			// The server ended the stream; its reason comes from CloseAndRecv.
			if _, rerr := stream.CloseAndRecv(); rerr != nil {
				return fmt.Errorf("send snapshot chunk: %w", rerr)
			}
			return fmt.Errorf("send snapshot chunk: %w", err)
		}
	}
	if _, err := stream.CloseAndRecv(); err != nil {
		return fmt.Errorf("finish snapshot stream: %w", err)
	}
	return nil
}
