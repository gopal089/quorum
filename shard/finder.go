package shard

import (
	"maps"
	"math"
	"slices"
)

// Finder is the part of a client of a sharded Quorum that finds the group to
// send a request to. It only decides: its user asks what Next says, tells
// Heard, Refused or Silent what came of it, and asks Next again, until a
// group carries out the request.
//
// The newest configuration says which group a shard should belong to. But the
// groups follow the configurations at their own pace, and a shard stays with
// its old owner until the new one is ready for it. So the shard may still be
// with the owner that some earlier configuration gives it to.
//
// Each group that refuses a request says which configuration it goes by for
// this shard, and that is a good hint. It also rules something out. The
// configurations give a shard to one owner after the other. A group that has
// not come as far as the configuration that made it the owner cannot have
// had the shard, so the shard has not come that far either. And a group that
// is past it has passed the shard on, so the shard is further on. The Finder
// keeps to the configurations in between, and so it cannot be sent back and
// forth between two groups that are both wrong.
//
// A group that does not answer at all cannot give a hint. Then the shard
// controller is asked how far the group has come.
//
// The zero value is ready to use. It remembers the configurations it has
// read, so one Finder should be used for all requests of a client.
type Finder struct {
	configs map[uint64]Config // configurations that have been read
	newest  uint64            // the number of the newest of them

	shard int
	by    uint64 // the configuration to go by for this shard, or Latest
	// The shard is with the owner that one of the configurations from lo to
	// hi gives it to, unless it has moved since the search began.
	lo, hi uint64
	silent bool // the group that by leads to does not answer
	wait   bool
}

// keepConfigs is how many configurations a Finder remembers. Older ones are
// read again if they are needed.
const keepConfigs = 50

// Step is what a client has to do next to find the group for its request.
type Step struct {
	// Group is the group to send the request to, according to configuration
	// Config, and Servers are its servers. If Group is NoGroup, there is
	// something to ask the shard controller first: a QUERY or GROUPS.
	Group   GroupID
	Servers []string
	Config  uint64
	Ask     Command
	// Wait says to wait a moment first. The Finder has asked everybody who
	// could have the shard: it is on its way from one group to another, or
	// its group is down.
	Wait bool
}

// Look starts to look for the group that serves shard i.
func (f *Finder) Look(i int) {
	f.shard, f.wait = i, false
	f.start(f.newest)
}

// start starts a round of asking with configuration num, or the newest one
// if num is 0.
func (f *Finder) start(num uint64) {
	f.lo, f.hi, f.by, f.silent = 1, math.MaxUint64-1, num, false
	if num == 0 {
		f.by = Latest
	}
}

// Next returns what to do now.
func (f *Finder) Next() Step {
	step := Step{Wait: f.wait}
	f.wait = false
	cfg, known := f.configs[f.by]
	switch {
	case f.silent && f.hi > f.newest:
		step.Ask = Command{Op: OpQuery, Num: Latest}
	case f.silent:
		step.Ask = Command{Op: OpGroups}
	case !known:
		step.Ask = Command{Op: OpQuery, Num: f.by}
	default:
		step.Group, step.Config = cfg.Shards[f.shard], cfg.Num
		step.Servers = cfg.Groups[step.Group]
	}
	return step
}

// Heard takes the shard controller's answer to Step.Ask. An error stands for
// no answer, or for one that is of no use.
func (f *Finder) Heard(asked Command, res Result, err error) {
	switch {
	case err != nil:
		// Without the controller, the best guess is what it said last. If it
		// never said anything, there is nothing to do but to ask again.
		f.start(f.newest)
		f.wait = true
	case asked.Op == OpGroups:
		f.silent = false
		f.Refused(res.Groups[f.configs[f.by].Shards[f.shard]].Finished)
	default:
		num := res.Config.Num
		if num == 0 { // no group has joined yet
			f.start(0)
			f.wait = true
			return
		}
		f.learn(res.Config)
		if asked.Num == Latest {
			f.hi = min(f.hi, num)
			if !f.silent {
				f.by = num
			}
		}
	}
}

func (f *Finder) learn(cfg Config) {
	if f.configs == nil {
		f.configs = make(map[uint64]Config)
	}
	f.configs[cfg.Num] = cfg
	f.newest = max(f.newest, cfg.Num)
	if len(f.configs) > keepConfigs {
		for _, num := range slices.Sorted(maps.Keys(f.configs)) {
			if num != f.by && num != cfg.Num {
				delete(f.configs, num)
				break
			}
		}
	}
}

// Refused says that the group has refused the request, because it does not
// serve the shard, and names the configuration that the group goes by for
// this shard: 0 if it has none.
func (f *Finder) Refused(at uint64) {
	asked, hint := f.by, at
	if at < asked {
		f.hi = min(f.hi, asked-1)
	} else {
		f.lo = max(f.lo, asked+1)
	}
	if at == 0 { // a new group: that says nothing about the others
		hint = asked - 1
	}
	if f.lo > f.hi {
		// Nobody has it, so it must be on its way. Start again with the group
		// that gets it.
		f.start(max(asked, hint))
		f.wait = true
		return
	}
	f.by = min(max(hint, f.lo), f.hi)
}

// Silent says that the group did not answer in time. The request may have
// been carried out, or not.
func (f *Finder) Silent() { f.silent = true }
