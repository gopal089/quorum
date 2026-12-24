package shard

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"

	"github.com/gopal089/quorum/internal/bugs"
)

// ErrStaleRequest is returned for a JOIN or LEAVE whose sequence number is
// lower than the latest one the controller has seen from the same client. A
// correct client never sends one: it only retries its latest request.
var ErrStaleRequest = errors.New("shard: request is older than the client's latest request")

// Result is the answer to a Command.
type Result struct {
	// Config is the configuration that a JOIN or LEAVE made, or that a
	// QUERY asked for. The caller owns it and may change it.
	Config Config
	// Duplicate reports that this JOIN or LEAVE (same ClientID and Seq) had
	// been carried out before. The answer is the one from that first time;
	// nothing was changed now.
	Duplicate bool
}

// Controller is the state of the shard controller: every configuration made
// so far and, for each client, the outcome of its latest request. It
// changes only through Apply, and the same commands in the same order
// always lead to the same state. That is what lets Raft replicate it: every
// node applies the same log, so every node holds the same configurations
// (Controller is a replica.StateMachine).
//
// A Controller is not safe for concurrent use.
type Controller struct {
	configs  History
	sum      uint64 // fingerprint of configs, for Hash
	sessions map[uint64]session

	bugs bugs.Set // planted bugs; zero in correct code
	node uint64   // for planted bugs only
}

// session is what the controller remembers about one client: the number of
// its latest JOIN or LEAVE and what came of it. Without it, a request that
// was carried out but whose answer got lost would be carried out again when
// the client retries.
type session struct {
	seq uint64
	num uint64   // the configuration it made
	err *refusal // or why it made none
}

// NewController returns a controller that knows no groups yet: it holds
// just configuration 0.
func NewController() *Controller {
	return &Controller{configs: NewHistory(), sessions: make(map[uint64]session)}
}

// NewControllerWithBugs returns a controller with planted bugs, for tests
// that check the test suite catches them. node is the ID of the node it is
// for, which correct code has no use for.
func NewControllerWithBugs(planted bugs.Set, node uint64) *Controller {
	c := NewController()
	c.bugs, c.node = planted, node
	return c
}

// add appends the next configuration.
func (c *Controller) add(cfg Config) {
	c.configs = append(c.configs, cfg)
	h := fnv.New64a()
	h.Write(binary.LittleEndian.AppendUint64(nil, c.sum))
	h.Write(appendConfig(nil, cfg))
	c.sum = h.Sum64()
}

// Apply carries out cmd and returns its answer. An error is an answer too:
// it wraps ErrGroupExists, ErrServerInUse, ErrUnknownGroup,
// ErrUnknownConfig, ErrStaleRequest or ErrInvalidCommand, and means that
// nothing changed.
//
// A JOIN or LEAVE that repeats the client's latest request returns that
// request's answer again, success or error, and changes nothing.
func (c *Controller) Apply(cmd Command) (Result, error) {
	if err := cmd.Validate(); err != nil {
		return Result{}, err
	}
	if cmd.ReadOnly() {
		return c.Read(cmd)
	}
	if last := c.sessions[cmd.ClientID]; cmd.Seq == last.seq {
		return c.answer(last, true)
	} else if cmd.Seq < last.seq {
		return Result{}, fmt.Errorf("%w: client %d sent request %d after request %d",
			ErrStaleRequest, cmd.ClientID, cmd.Seq, last.seq)
	}

	next, err := c.configs.Answer(cmd)
	if err == nil && len(next.Groups) > 0 && c.bugs.Has(bugs.UnstableRebalance) {
		// Planted bug (g): serve the groups in an order that depends on the
		// node, not on the state. This is what a loop over the Groups map
		// would do, which Go walks in a random order; the node's ID makes the
		// same mistake in a way that a seed can replay.
		ids := byID(next.Groups)
		first := int(c.node % uint64(len(ids)))
		next.Shards = rebalance(c.configs[len(c.configs)-1].Shards, append(ids[first:], ids[:first]...))
	}
	s := session{seq: cmd.Seq, num: next.Num}
	switch {
	case err == nil:
		c.add(next)
	case !errors.As(err, &s.err):
		// Unreachable: Validate has ruled out everything else.
		return Result{}, err
	}
	c.sessions[cmd.ClientID] = s
	return c.answer(s, false)
}

// answer returns what the client with session s is told.
func (c *Controller) answer(s session, duplicate bool) (Result, error) {
	if s.err != nil {
		return Result{Duplicate: duplicate}, s.err
	}
	return Result{Config: c.configs[s.num].Clone(), Duplicate: duplicate}, nil
}

// Read answers a QUERY. Unlike Apply, it never changes anything, so it can
// be called on the state of a leader without going through the log.
func (c *Controller) Read(cmd Command) (Result, error) {
	if !cmd.ReadOnly() {
		return Result{}, fmt.Errorf("%w: %s is not a read", ErrInvalidCommand, cmd.Op)
	}
	cfg, err := c.configs.Answer(cmd)
	if err != nil {
		return Result{}, err
	}
	return Result{Config: cfg.Clone()}, nil
}

// Query returns configuration num, or the newest one if num is Latest.
func (c *Controller) Query(num uint64) (Config, error) {
	res, err := c.Read(Command{Op: OpQuery, Num: num})
	return res.Config, err
}

// Hash returns a fingerprint of the whole state, session table included.
// Two controllers that applied the same commands in the same order have the
// same hash.
func (c *Controller) Hash() uint64 {
	h := fnv.New64a()
	b := binary.LittleEndian.AppendUint64(nil, c.sum)
	h.Write(c.appendSessions(b))
	return h.Sum64()
}

// Encode returns cmd as it is stored in the log. It refuses invalid
// commands, so they never get there.
func (c *Controller) Encode(cmd Command) ([]byte, error) { return cmd.MarshalBinary() }

// Decode reads back what Encode wrote.
func (c *Controller) Decode(data []byte) (Command, error) {
	var cmd Command
	err := cmd.UnmarshalBinary(data)
	return cmd, err
}

// ReadOnly reports whether cmd changes nothing, so that Read can answer it.
func (c *Controller) ReadOnly(cmd Command) bool { return cmd.ReadOnly() }

// ErrBadSnapshot is returned (wrapped) by Restore for data that is not a
// snapshot made by Snapshot.
var ErrBadSnapshot = errors.New("shard: bad snapshot")

// snapshotMagic starts every snapshot, followed by the format version.
const (
	snapshotMagic   = "QSC"
	snapshotVersion = 1
)

// How a snapshot stores the outcome of a client's latest request.
const (
	outcomeDone byte = iota
	outcomeGroupExists
	outcomeUnknownGroup
	outcomeServerInUse
)

// Snapshot returns the whole state, encoded so that Restore rebuilds
// exactly the same one. Groups and clients are written in order of their
// IDs, so equal states give equal bytes.
//
// Every configuration is stored as it is, with the owner of every shard,
// rather than as the change that made it: a later version of Quorum may
// spread shards differently, and must not rewrite history when it replays
// the changes.
//
// Layout (all numbers are uvarints):
//
//	"QSC" version
//	count, then per configuration from 1 up:
//	        the owner of each of the shards,
//	        group count, then per group: id, server count, servers
//	count, then per client:
//	        id, seq, outcome (1 byte), configuration, for an error the group,
//	        and for a server in use its length and bytes
func (c *Controller) Snapshot() []byte {
	b := append([]byte(snapshotMagic), snapshotVersion)
	b = binary.AppendUvarint(b, uint64(len(c.configs)-1))
	for _, cfg := range c.configs[1:] {
		b = appendConfig(b, cfg)
	}
	return c.appendSessions(b)
}

func (c *Controller) appendSessions(b []byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(c.sessions)))
	for _, id := range slices.Sorted(maps.Keys(c.sessions)) {
		s := c.sessions[id]
		b = binary.AppendUvarint(b, id)
		b = binary.AppendUvarint(b, s.seq)
		switch {
		case s.err == nil:
			b = append(b, outcomeDone)
			b = binary.AppendUvarint(b, s.num)
		case s.err.why == ErrGroupExists:
			b = append(b, outcomeGroupExists)
			b = binary.AppendUvarint(b, s.err.num)
			b = binary.AppendUvarint(b, uint64(s.err.group))
		case s.err.why == ErrServerInUse:
			b = append(b, outcomeServerInUse)
			b = binary.AppendUvarint(b, s.err.num)
			b = binary.AppendUvarint(b, uint64(s.err.group))
			b = appendServer(b, s.err.server)
		default:
			b = append(b, outcomeUnknownGroup)
			b = binary.AppendUvarint(b, s.err.num)
			b = binary.AppendUvarint(b, uint64(s.err.group))
		}
	}
	return b
}

// Restore replaces the whole state with a snapshot made by Snapshot. On
// error the state is left as it was.
func (c *Controller) Restore(snapshot []byte) error {
	d := decoder{b: snapshot, bad: ErrBadSnapshot}
	for i := range len(snapshotMagic) {
		if d.byte("header") != snapshotMagic[i] {
			d.fail("wrong header")
		}
	}
	if v := d.byte("version"); v != snapshotVersion {
		d.fail("unknown version %d", v)
	}

	fresh := NewController()
	for num := range d.count("configurations", 1<<40) {
		cfg := d.config()
		cfg.Num = uint64(num) + 1
		if err := cfg.Validate(); err != nil {
			d.fail("configuration %d: %v", cfg.Num, err)
		}
		if d.err != nil {
			return d.err
		}
		fresh.add(cfg)
	}
	for range d.count("clients", 1<<40) {
		id := d.uvarint("client ID")
		s := d.session()
		if _, again := fresh.sessions[id]; again || id == 0 || s.seq == 0 {
			d.fail("bad or repeated client %d with sequence number %d", id, s.seq)
		}
		if newest := uint64(len(fresh.configs) - 1); s.num > newest || s.err != nil && s.err.num > newest {
			d.fail("client %d's answer is a configuration that does not exist", id)
		}
		if d.err != nil {
			return d.err
		}
		fresh.sessions[id] = s
	}
	if err := d.finish(); err != nil {
		return err
	}
	c.configs, c.sum, c.sessions = fresh.configs, fresh.sum, fresh.sessions
	return nil
}

func (d *decoder) session() session {
	s := session{seq: d.uvarint("sequence number")}
	outcome := d.byte("outcome")
	num := d.uvarint("configuration number")
	switch outcome {
	case outcomeDone:
		s.num = num
	case outcomeGroupExists:
		s.err = &refusal{why: ErrGroupExists, group: GroupID(d.uvarint("group")), num: num}
	case outcomeUnknownGroup:
		s.err = &refusal{why: ErrUnknownGroup, group: GroupID(d.uvarint("group")), num: num}
	case outcomeServerInUse:
		s.err = &refusal{why: ErrServerInUse, group: GroupID(d.uvarint("group")), num: num, server: d.server()}
	default:
		d.fail("unknown outcome %d", outcome)
	}
	return s
}
