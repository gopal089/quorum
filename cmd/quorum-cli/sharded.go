package main

import (
	"context"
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
// at opts.Servers.
func runSharded(ctx context.Context, opts client.Options, cmd string, args []string, stdout io.Writer) error {
	switch cmd {
	case "leader":
		return fmt.Errorf("a sharded Quorum has a leader in every cluster: name the nodes of one of them with -servers, or see status")
	case "join", "leave", "query":
		return runController(ctx, opts, cmd, args, stdout)
	}
	c, err := client.NewSharded(opts)
	if err != nil {
		return err
	}
	if cmd != "status" {
		return runKey(ctx, c, cmd, args, stdout)
	}
	st, err := c.Status(ctx)
	fmt.Fprintln(stdout, "shard controller")
	printStatus(stdout, st.Controller, "CONFIG", func(st client.NodeStatus) uint64 { return st.Config })
	if err != nil {
		return fmt.Errorf("find the groups: %w", err)
	}
	for _, id := range slices.Sorted(maps.Keys(st.Groups)) {
		fmt.Fprintf(stdout, "\ngroup %d: %s\n", id, role(st, id))
		printStatus(stdout, st.Groups[id], "KEYS", keys)
	}
	fmt.Fprintf(stdout, "\n%s\n", inUse(st.Newest))
	return nil
}

// role says what a group does.
func role(st client.ShardedStatus, id shard.GroupID) string {
	if _, ok := st.InUse.Groups[id]; !ok {
		return "serves nothing, because it joined later than the first groups"
	}
	serves := fmt.Sprintf("serves %d of the %d shards", st.InUse.Owned()[id], shard.Count)
	if _, ok := st.Newest.Groups[id]; !ok {
		serves += ", although it has left: its data cannot move yet"
	}
	return serves
}

// inUse says what it means that newest is the newest configuration.
func inUse(newest shard.Config) string {
	switch {
	case newest.Num < shard.InUse:
		return "There are no groups yet, so nothing is stored. Add some with: quorum-cli join"
	case newest.Num == shard.InUse:
		return fmt.Sprintf("Configuration %d is in use.", newest.Num)
	default:
		return fmt.Sprintf("Configuration %d is in use. Configuration %d is newer, but groups and clients stay on %d: data cannot move between groups yet.",
			shard.InUse, newest.Num, shard.InUse)
	}
}

// runController runs join, leave or query, and prints the configuration
// that comes out of it.
func runController(ctx context.Context, opts client.Options, cmd string, args []string, stdout io.Writer) error {
	c, err := client.NewController(opts)
	if err != nil {
		return err
	}
	var cfg shard.Config
	switch cmd {
	case "join":
		groups, err := parseGroups(args)
		if err != nil {
			return err
		}
		if err := checkNodes(ctx, groups); err != nil {
			return err
		}
		if cfg, err = c.Join(ctx, groups); err != nil {
			return err
		}
	case "leave":
		id, err := parseGroupID(args[0])
		if err != nil {
			return err
		}
		if cfg, err = c.Leave(ctx, id); err != nil {
			return err
		}
		printConfig(stdout, cfg)
		fmt.Fprintln(stdout, inUse(cfg))
		if used, err := c.Query(ctx, shard.InUse); err == nil && len(used.Groups[id]) > 0 {
			fmt.Fprintf(stdout, "So keep the nodes of group %d running: they still store its %d shards.\n", id, used.Owned()[id])
		}
		return nil
	default: // query
		num := shard.Latest
		if len(args) > 0 {
			if num, err = strconv.ParseUint(args[0], 10, 64); err != nil {
				return fmt.Errorf("%q is not the number of a configuration", args[0])
			}
		}
		if cfg, err = c.Query(ctx, num); err != nil {
			return err
		}
		if num != shard.Latest {
			printConfig(stdout, cfg)
			return nil
		}
	}
	printConfig(stdout, cfg)
	fmt.Fprintln(stdout, inUse(cfg))
	return nil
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

// checkNodes asks the nodes that are about to join which group they are part
// of. It returns an error if one of them names another group than it is
// listed under. The shard controller does not notice such a mix-up, and
// after the first join it could not be put right any more: the groups in it
// are the ones that store everything. Nodes that do not answer are fine:
// they may be started later.
func checkNodes(ctx context.Context, groups map[shard.GroupID][]string) error {
	for _, id := range slices.Sorted(maps.Keys(groups)) {
		c, err := client.New(client.Options{Servers: groups[id], AttemptTimeout: time.Second})
		if err != nil {
			return err
		}
		for _, st := range c.Status(ctx) {
			switch {
			case st.Err != nil || st.Group == uint64(id):
			case st.Group == 0:
				return fmt.Errorf("%s is not a node of a data group: start it with -group %d", st.URL, id)
			default:
				return fmt.Errorf("%s is a node of group %d, not of group %d", st.URL, st.Group, id)
			}
		}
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
