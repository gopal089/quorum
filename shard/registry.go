package shard

import (
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
)

// Registry is what the shard controller knows: every configuration so far,
// and how far each group has come with them.
//
// It holds the rules and nothing else. Controller adds what a replicated
// service needs, such as recognising retries, and package checker compares
// the answers of a whole cluster with those of a single Registry.
type Registry struct {
	configs History
	sum     uint64 // fingerprint of configs, for Hash
	// finished has an entry for every group that ever joined; see
	// Progress.Finished. left has one for each group that is not in the
	// newest configuration; see Progress.Left.
	finished, left map[GroupID]uint64
}

// NewRegistry returns a registry that knows nothing but configuration 0.
func NewRegistry() *Registry {
	return &Registry{configs: NewHistory(), finished: make(map[GroupID]uint64), left: make(map[GroupID]uint64)}
}

// Clone returns a copy of r, which can be changed without changing r.
func (r *Registry) Clone() *Registry {
	return &Registry{configs: slices.Clip(r.configs), sum: r.sum, finished: maps.Clone(r.finished), left: maps.Clone(r.left)}
}

// Equal reports whether r and s know the same.
func (r *Registry) Equal(s *Registry) bool {
	return r.sum == s.sum && maps.Equal(r.finished, s.finished) && slices.EqualFunc(r.configs, s.configs, Config.Equal)
}

// Hash returns a fingerprint of everything in r.
func (r *Registry) Hash() uint64 {
	h := fnv.New64a()
	h.Write(r.appendFinished(binary.LittleEndian.AppendUint64(nil, r.sum)))
	return h.Sum64()
}

// appendFinished encodes how far each group has come, in order of their IDs.
func (r *Registry) appendFinished(b []byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(r.finished)))
	for _, id := range slices.Sorted(maps.Keys(r.finished)) {
		b = binary.AppendUvarint(b, uint64(id))
		b = binary.AppendUvarint(b, r.finished[id])
	}
	return b
}

// Newest returns the newest configuration. It shares memory with r.
func (r *Registry) Newest() Config { return r.configs[len(r.configs)-1] }

// Progress says how far a group has come in following the configurations.
type Progress struct {
	// Servers are the group's servers, as in the last configuration that has
	// the group.
	Servers []string `json:"servers"`
	// Finished is the number of the newest configuration that the group has
	// finished: every shard that had to move to it or away from it, because
	// of this configuration or an earlier one, has moved. A group that has
	// just joined has finished the configuration before the one it joined
	// with, since it had nothing to do until then.
	Finished uint64 `json:"finished"`
	// Left is the number of the configuration that removed the group, or 0
	// for a group that is in the newest configuration.
	Left uint64 `json:"left,omitempty"`
	// NeededBy lists the groups that may still need an answer from a group
	// that has left. They have not finished a configuration that the group
	// was part of, so they may just now be handing a shard over to it.
	NeededBy []GroupID `json:"needed_by,omitempty"`
	// SafeToStop says that the group can be shut down for good, and its data
	// deleted: it has left, has handed over everything it stored, and no
	// other group needs it any more.
	SafeToStop bool `json:"safe_to_stop"`
}

// Groups returns the progress of every group that ever joined.
func (r *Registry) Groups() map[GroupID]Progress {
	out := make(map[GroupID]Progress, len(r.finished))
	for id, finished := range r.finished {
		p := Progress{Finished: finished, Left: r.left[id]}
		last := r.Newest()
		if p.Left != 0 {
			last = r.configs[p.Left-1]
			p.NeededBy = r.neededBy(id)
			p.SafeToStop = finished >= p.Left && len(p.NeededBy) == 0
		}
		p.Servers = slices.Clone(last.Groups[id])
		out[id] = p
	}
	return out
}

// neededBy returns the groups that may still need an answer from group id,
// which has left.
//
// A group needs another one's answer when it hands a shard over: it keeps
// its copy until the new owner says that it has saved the shard. The new
// owner may have done that long ago, but if the answer got lost, the old one
// asks again, and cannot go on before it knows. The last shards that went to
// group id did so with the configuration before the one that removed it. So
// id is needed until everybody has finished that one. A group that has left
// itself only has to finish the configuration that removed it: after that it
// has nothing to hand over.
func (r *Registry) neededBy(id GroupID) []GroupID {
	var out []GroupID
	for _, other := range slices.Sorted(maps.Keys(r.finished)) {
		must := r.left[id] - 1
		if left, ok := r.left[other]; ok {
			must = min(must, left)
		}
		if other != id && r.finished[other] < must {
			out = append(out, other)
		}
	}
	return out
}

// Do carries out cmd, which must be valid, and returns its answer. The
// answer to a QUERY shares memory with r. An error means that nothing has
// changed.
func (r *Registry) Do(cmd Command) (Result, error) {
	switch cmd.Op {
	case OpGroups:
		return Result{Groups: r.Groups()}, nil
	case OpFinish:
		return Result{}, r.finish(cmd.Group, cmd.Num)
	}
	cfg, err := r.configs.Answer(cmd)
	if err == nil && !cmd.ReadOnly() {
		r.add(cfg)
	}
	return Result{Config: cfg}, err
}

// add makes cfg the newest configuration.
func (r *Registry) add(cfg Config) {
	prev := r.Newest()
	for id := range cfg.Groups {
		if _, was := prev.Groups[id]; was {
			continue
		}
		// The group joins. If it is new, or is done with the configuration that
		// removed it last time, there was nothing to do for it until now.
		if left, back := r.left[id]; !back || r.finished[id] >= left {
			r.finished[id] = cfg.Num - 1
		}
		delete(r.left, id)
	}
	for id := range prev.Groups {
		if _, is := cfg.Groups[id]; !is {
			r.left[id] = cfg.Num
		}
	}
	r.configs = append(r.configs, cfg)
	h := fnv.New64a()
	h.Write(binary.LittleEndian.AppendUint64(nil, r.sum))
	h.Write(appendConfig(nil, cfg))
	r.sum = h.Sum64()
}

// finish records that a group has finished configuration num.
func (r *Registry) finish(id GroupID, num uint64) error {
	finished, known := r.finished[id]
	newest := r.Newest().Num
	switch {
	case !known:
		return &refusal{why: ErrUnknownGroup, group: id, num: newest}
	case num > newest:
		return fmt.Errorf("%w: group %d says it has finished %d, the newest is %d", ErrUnknownConfig, id, num, newest)
	}
	r.finished[id] = max(finished, num)
	return nil
}
