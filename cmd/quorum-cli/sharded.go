package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/gopal089/quorum/client"
	"github.com/gopal089/quorum/shard"
)

// runSharded runs a command on a sharded Quorum, whose shard controller is
// at opts.Servers. wait says whether join and leave wait until the shards
// have moved.
func runSharded(ctx context.Context, opts client.Options, cmd string, args []string, wait bool, stdout io.Writer) error {
	if cmd == "leader" {
		return fmt.Errorf("a sharded Quorum has a leader in every cluster: name the nodes of one of them with -servers, or see status")
	}
	c, err := client.NewSharded(opts)
	if err != nil {
		return err
	}
	switch cmd {
	case "status":
		return showStatus(ctx, c, stdout)
	case "join", "leave", "query":
		ctl, err := client.NewController(opts)
		if err != nil {
			return err
		}
		a := admin{ctl: ctl, all: c, patience: opts.Timeout, wait: wait, out: stdout}
		switch cmd {
		case "join":
			return a.join(ctx, args)
		case "leave":
			return a.leave(ctx, args[0])
		default:
			return a.query(ctx, args)
		}
	default:
		return runKey(ctx, c, cmd, args, stdout)
	}
}

// admin adds and removes data groups.
type admin struct {
	ctl      *client.Controller
	all      *client.Sharded
	patience time.Duration // how long to wait without anything happening
	wait     bool
	out      io.Writer
}

func (a admin) join(ctx context.Context, args []string) error {
	groups, err := parseGroups(args)
	if err != nil {
		return err
	}
	if err := checkNodes(ctx, groups, a.patience); err != nil {
		return err
	}
	cfg, err := a.ctl.Join(ctx, groups)
	if err != nil {
		return err
	}
	printConfig(a.out, cfg)
	if !a.wait {
		return nil
	}
	return a.follow(ctx, cfg, func(st client.ShardedStatus) outlook {
		waiting, left := unfinished(st, cfg)
		if len(waiting) == 0 {
			return outlook{done: fmt.Sprintf("All shards are in place. Every group has finished configuration %d.", cfg.Num)}
		}
		return outlook{left: left, obstacle: fmt.Sprintf("%s not finished configuration %d yet", groupsHave(waiting), cfg.Num)}
	})
}

func (a admin) leave(ctx context.Context, arg string) error {
	id, err := parseGroupID(arg)
	if err != nil {
		return err
	}
	cfg, err := a.ctl.Leave(ctx, id)
	if err != nil {
		return err
	}
	printConfig(a.out, cfg)
	fmt.Fprintf(a.out, "Group %d has to hand over its shards now. Keep its nodes running until it is safe to shut them down.\n", id)
	if !a.wait {
		fmt.Fprintln(a.out, "See when that is with: quorum-cli status")
		return nil
	}
	return a.follow(ctx, cfg, func(st client.ShardedStatus) outlook {
		g := st.Groups[id]
		switch {
		case g.Left == 0:
			return outlook{failed: fmt.Errorf("somebody has added group %d again, so it must keep running", id)}
		case g.SafeToStop:
			return outlook{done: fmt.Sprintf("Group %d has handed over everything, and nobody needs it any more. It is SAFE TO SHUT DOWN now.", id)}
		case g.Finished >= g.Left:
			return outlook{obstacle: fmt.Sprintf("group %d has nothing left, but %s still need an answer from it", id, mayNeed(g.NeededBy))}
		}
		_, left := unfinished(st, cfg)
		return outlook{left: left, obstacle: fmt.Sprintf("group %d %s", id, busyWith(g))}
	})
}

// outlook says how far the shards are on their way.
type outlook struct {
	done     string // what to tell the user if all is done
	failed   error  // if it will never be
	left     int    // how many shards are left to move
	obstacle string // what is still in the way
}

// follow watches how the shards move to where configuration cfg wants them,
// until look says that it is done. It gives up once nothing has changed for
// as long as the user is ready to wait.
func (a admin) follow(ctx context.Context, cfg shard.Config, look func(client.ShardedStatus) outlook) error {
	last, since := "", time.Now()
	var told time.Time // when the user was last told how far it is
	for shown := 0; ; time.Sleep(100 * time.Millisecond) {
		var o outlook
		st, err := a.all.Status(ctx)
		if err != nil {
			o.obstacle = err.Error()
		} else {
			o = look(st)
		}
		switch {
		case o.failed != nil:
			return o.failed
		case o.done != "":
			fmt.Fprintln(a.out, o.done)
			return nil
		}
		if now := fmt.Sprint(o.left, arrived(st), o.obstacle); now != last {
			last, since = now, time.Now()
		}
		if o.left > 0 && o.left != shown && time.Since(told) >= tellEvery {
			shown, told = o.left, time.Now()
			fmt.Fprintf(a.out, "  %s left to move\n", shards(o.left))
		}
		if time.Since(since) > a.patience {
			return fmt.Errorf("configuration %d is made, but nothing has moved for %v: %s. The shards will move as soon as they can; see how far they are with: quorum-cli status",
				cfg.Num, a.patience, o.obstacle)
		}
	}
}

// tellEvery is how often follow tells the user how many shards are left.
const tellEvery = 500 * time.Millisecond

func shards(n int) string {
	if n == 1 {
		return "1 shard"
	}
	return fmt.Sprintf("%d shards", n)
}

// arrived returns how many bytes of shards that are on their way have
// arrived so far. If only this changes, a large shard is moving.
func arrived(st client.ShardedStatus) uint64 {
	n := uint64(0)
	for _, g := range st.Groups {
		if node, ok := g.Latest(); ok {
			n += node.ArrivedBytes
		}
	}
	return n
}

// unfinished returns the groups that have not finished configuration cfg,
// and how many shards are left to move because of it, as far as anybody
// says.
func unfinished(st client.ShardedStatus, cfg shard.Config) (ids []shard.GroupID, left int) {
	for _, id := range slices.Sorted(maps.Keys(st.Groups)) {
		g := st.Groups[id]
		if g.Finished >= cfg.Num || g.Left != 0 && g.Left < cfg.Num && g.Finished >= g.Left {
			continue
		}
		ids = append(ids, id)
		if node, ok := g.Latest(); ok && node.Config == cfg.Num {
			left += node.Leaving
		}
	}
	return ids, left
}

// groupsHave lists groups for a sentence, such as "group 1 has" or "groups 1
// and 3 have".
func groupsHave(ids []shard.GroupID) string {
	if len(ids) == 1 {
		return fmt.Sprintf("group %d has", ids[0])
	}
	return list(ids) + " have"
}

func mayNeed(ids []shard.GroupID) string {
	if len(ids) == 1 {
		return fmt.Sprintf("group %d may", ids[0])
	}
	return list(ids) + " may"
}

func list(ids []shard.GroupID) string {
	names := make([]string, len(ids))
	for i, id := range ids {
		names[i] = strconv.FormatUint(uint64(id), 10)
	}
	last := len(names) - 1
	return "groups " + strings.Join(names[:last], ", ") + " and " + names[last]
}

func (a admin) query(ctx context.Context, args []string) error {
	num := shard.Latest
	if len(args) > 0 {
		var err error
		if num, err = strconv.ParseUint(args[0], 10, 64); err != nil {
			return fmt.Errorf("%q is not the number of a configuration", args[0])
		}
	}
	cfg, err := a.ctl.Query(ctx, num)
	if err != nil {
		return err
	}
	printConfig(a.out, cfg)
	if num != shard.Latest {
		return nil
	}
	groups, err := a.ctl.Groups(ctx)
	if err != nil {
		return err
	}
	st := client.ShardedStatus{Newest: cfg, Groups: make(map[shard.GroupID]client.GroupStatus)}
	for id, p := range groups {
		st.Groups[id] = client.GroupStatus{Progress: p}
	}
	fmt.Fprintln(a.out, progress(st))
	return nil
}

// progress says how far the groups are with the newest configuration.
func progress(st client.ShardedStatus) string {
	if st.Newest.Num == 0 {
		return "There are no groups yet, so nothing is stored. Add some with: quorum-cli join"
	}
	waiting, _ := unfinished(st, st.Newest)
	if len(waiting) == 0 {
		return fmt.Sprintf("Every group has finished configuration %d.", st.Newest.Num)
	}
	return fmt.Sprintf("Shards are still moving: %s not finished configuration %d yet.", groupsHave(waiting), st.Newest.Num)
}

func showStatus(ctx context.Context, c *client.Sharded, stdout io.Writer) error {
	st, err := c.Status(ctx)
	fmt.Fprintln(stdout, "shard controller")
	printStatus(stdout, st.Controller, "CONFIG", func(st client.NodeStatus) uint64 { return st.Config })
	if err != nil {
		return fmt.Errorf("find the groups: %w", err)
	}
	for _, id := range slices.Sorted(maps.Keys(st.Groups)) {
		g := st.Groups[id]
		if _, up := g.Latest(); !up && g.SafeToStop {
			continue // it was shut down, as it should be
		}
		fmt.Fprintf(stdout, "\ngroup %d: %s\n", id, describeGroup(g))
		printStatus(stdout, g.Nodes, "KEYS", keys)
	}
	fmt.Fprintf(stdout, "\n%s\n", progress(st))
	return nil
}

// describeGroup says what a group does.
func describeGroup(g client.GroupStatus) string {
	switch {
	case g.Left == 0:
		return busyWith(g)
	case g.SafeToStop:
		return fmt.Sprintf("left with configuration %d and has handed over everything. SAFE TO SHUT DOWN", g.Left)
	case g.Finished >= g.Left:
		return fmt.Sprintf("left with configuration %d and has nothing left, but keep it running: %s still need an answer from it", g.Left, mayNeed(g.NeededBy))
	default:
		return fmt.Sprintf("left with configuration %d, but keep it running: it %s", g.Left, busyWith(g))
	}
}

// busyWith says which shards a group serves, and which ones are on the move,
// according to its own nodes.
func busyWith(g client.GroupStatus) string {
	node, ok := g.Latest()
	switch {
	case !ok:
		return fmt.Sprintf("does not answer; as far as it has said, it has finished configuration %d", g.Finished)
	case node.Config == 0:
		return "has no configuration yet"
	}
	s := fmt.Sprintf("serves %d of the %d shards", node.Shards, shard.Count)
	if node.Leaving > 0 {
		s += fmt.Sprintf(", still has to hand over %d", node.Leaving)
	}
	if node.Arriving > 0 {
		s += fmt.Sprintf(", waits for %d", node.Arriving)
	}
	return fmt.Sprintf("%s (configuration %d)", s, node.Config)
}

// parseGroups parses arguments like "1=http://a:1,http://a:2".
func parseGroups(args []string) (map[shard.GroupID][]string, error) {
	groups := make(map[shard.GroupID][]string)
	for _, arg := range args {
		idText, servers, ok := strings.Cut(arg, "=")
		if !ok || servers == "" {
			return nil, fmt.Errorf("%q is not a group: write its ID and its nodes' URLs, like 1=http://127.0.0.1:8711,http://127.0.0.1:8712", arg)
		}
		id, err := parseGroupID(idText)
		if err != nil {
			return nil, err
		}
		if _, twice := groups[id]; twice {
			return nil, fmt.Errorf("group %d is listed twice", id)
		}
		groups[id] = strings.Split(servers, ",")
	}
	return groups, nil
}

// checkNodes makes sure that the groups that are about to join are what they
// should be: that their nodes are part of these groups, and that each group
// runs, which shows in that it has a leader. The shard controller believes
// whatever it is told. But if a group joined that is not there, its shards
// could not move to it, and no other change could begin before that.
//
// A group that has just been started may need a moment, so checkNodes waits
// for a leader, but not longer than patience.
func checkNodes(ctx context.Context, groups map[shard.GroupID][]string, patience time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	for _, id := range slices.Sorted(maps.Keys(groups)) {
		c, err := client.New(client.Options{Servers: groups[id], AttemptTimeout: time.Second})
		if err != nil {
			return err
		}
		for {
			err := checkGroup(ctx, c, id)
			if !errors.Is(err, client.ErrNoLeader) {
				if err != nil {
					return err
				}
				break
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("group %d is not running: none of its nodes is a leader. Start at least a majority of them first, or no shard can move to the group", id)
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	return nil
}

// checkGroup asks the nodes of one group once. It returns client.ErrNoLeader
// if everything is right except that there is no leader.
func checkGroup(ctx context.Context, c *client.Client, id shard.GroupID) error {
	led := false
	for _, st := range c.Status(ctx) {
		switch {
		case st.Err != nil: // it may be started later
		case st.Group == 0:
			return fmt.Errorf("%s is not a node of a data group: start it with -group %d", st.URL, id)
		case st.Group != uint64(id):
			return fmt.Errorf("%s is a node of group %d, not of group %d", st.URL, st.Group, id)
		default:
			led = led || st.Role == "leader"
		}
	}
	if !led {
		return client.ErrNoLeader
	}
	return nil
}

func parseGroupID(s string) (shard.GroupID, error) {
	id, err := strconv.ParseUint(s, 10, 64)
	if err != nil || id == 0 {
		return 0, fmt.Errorf("%q is not a group ID: it must be a number from 1 up", s)
	}
	return shard.GroupID(id), nil
}

// printConfig prints one line per group of a configuration.
func printConfig(w io.Writer, cfg shard.Config) {
	fmt.Fprintf(w, "configuration %d\n", cfg.Num)
	if len(cfg.Groups) == 0 {
		return
	}
	owned := cfg.Owned()
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "GROUP\tSHARDS\tWHICH\tNODES")
	for _, id := range slices.Sorted(maps.Keys(cfg.Groups)) {
		fmt.Fprintf(tw, "%d\t%d\t%s\t%s\n", id, owned[id], shardsOf(cfg, id), strings.Join(cfg.Groups[id], " "))
	}
	tw.Flush()
}

// shardsOf lists the shards a group owns, like "0-20,32-41,63".
func shardsOf(cfg shard.Config, id shard.GroupID) string {
	var parts []string
	for i := 0; i < shard.Count; i++ {
		if cfg.Shards[i] != id {
			continue
		}
		first := i
		for i+1 < shard.Count && cfg.Shards[i+1] == id {
			i++
		}
		if i == first {
			parts = append(parts, strconv.Itoa(first))
		} else {
			parts = append(parts, fmt.Sprintf("%d-%d", first, i))
		}
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, ",")
}
