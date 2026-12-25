package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/gopal089/quorum/client"
	"github.com/gopal089/quorum/shard"
)

// defaultServers is where scripts/cluster.sh runs its five nodes.
const defaultServers = "http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083,http://127.0.0.1:8084,http://127.0.0.1:8085"

var (
	errUsage    = errors.New("usage error")
	errNotFound = errors.New("key not found")
)

func main() {
	err := run(os.Args[1:], os.Stdout, os.Stderr)
	switch {
	case err == nil:
	case errors.Is(err, errUsage):
		os.Exit(2)
	default:
		fmt.Fprintln(os.Stderr, "quorum-cli:", err)
		os.Exit(1)
	}
}

const usageText = `usage: quorum-cli [flags] <command> [arguments]

commands:
  put KEY VALUE      set KEY to VALUE
  append KEY VALUE   add VALUE to the end of KEY's value
  get KEY            print KEY's value
  delete KEY         remove KEY
  status             show every node's role, term and progress
  leader             print the leader's node ID

A sharded Quorum divides the keys over several clusters, called data groups.
With -controllers, the commands above (but not leader) work on all of it, and
there are three more, for its shard controller:
  join ID=URL,URL,... [ID=URL,...]
                     add data groups, with the URLs of their nodes, and wait
                     until they have got their shards
  leave ID           remove a data group, and wait until it has handed over
                     its shards and is safe to shut down
  query [NUMBER]     show which group owns which shards, in the newest
                     configuration or in configuration NUMBER

flags:
`

// commands lists the fewest and the most arguments each command takes.
var commands = map[string]struct{ min, max int }{
	"put": {2, 2}, "append": {2, 2}, "get": {1, 1}, "delete": {1, 1}, "status": {0, 0}, "leader": {0, 0},
	"join": {1, shard.MaxJoin}, "leave": {1, 1}, "query": {0, 1},
}

func run(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("quorum-cli", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(stderr, usageText)
		fs.PrintDefaults()
	}
	servers := fs.String("servers", envOr("QUORUM_SERVERS", defaultServers), "comma-separated node URLs (also read from $QUORUM_SERVERS)")
	controllers := fs.String("controllers", os.Getenv("QUORUM_CONTROLLERS"),
		"for a sharded Quorum, instead of -servers: comma-separated URLs of the shard controller's nodes (also read from $QUORUM_CONTROLLERS)")
	timeout := fs.Duration("timeout", 15*time.Second, "how long to keep retrying one command, or to wait for shards that do not move")
	wait := fs.Bool("wait", true, "join and leave: wait until the shards have moved")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return errUsage
	}
	badUsage := func(format string, a ...any) error {
		fmt.Fprintf(stderr, format+"\n", a...)
		fs.Usage()
		return errUsage
	}
	args = fs.Args()
	if len(args) == 0 {
		fs.Usage()
		return errUsage
	}
	cmd, rest := args[0], args[1:]
	switch want, known := commands[cmd]; {
	case !known:
		return badUsage("unknown command %q", cmd)
	case want.min == want.max && len(rest) != want.min:
		return badUsage("%s takes %d argument(s)", cmd, want.min)
	case len(rest) < want.min || len(rest) > want.max:
		return badUsage("%s takes %d to %d arguments", cmd, want.min, want.max)
	}
	given := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { given[f.Name] = true })
	switch {
	case given["servers"] && given["controllers"]:
		return badUsage("use -servers for one cluster or -controllers for a sharded Quorum, not both")
	case given["servers"]:
		*controllers = "" // what the command line says counts more than the environment
	}

	ctx := context.Background()
	if *controllers != "" {
		return runSharded(ctx, client.Options{Servers: strings.Split(*controllers, ","), Timeout: *timeout}, cmd, rest, *wait, stdout)
	}
	c, err := client.New(client.Options{Servers: strings.Split(*servers, ","), Timeout: *timeout})
	if err != nil {
		return err
	}
	switch cmd {
	case "put", "append", "delete", "get":
		return runKey(ctx, c, cmd, rest, stdout)
	case "join", "leave", "query":
		return fmt.Errorf("%s is a command for a shard controller: give its URLs with -controllers or in $QUORUM_CONTROLLERS", cmd)
	case "leader":
		st, err := c.Leader(ctx)
		if err != nil {
			return err
		}
		fmt.Fprintln(stdout, st.ID)
		return nil
	default: // status
		printStatus(stdout, c.Status(ctx), "KEYS", keys)
		return nil
	}
}

// store is what reads and writes keys: a *client.Client or a
// *client.Sharded.
type store interface {
	Put(ctx context.Context, key string, value []byte) error
	Append(ctx context.Context, key string, value []byte) error
	Delete(ctx context.Context, key string) error
	Get(ctx context.Context, key string) (value []byte, found bool, err error)
}

// runKey runs one of the commands for a key: put, append, delete or get.
func runKey(ctx context.Context, s store, cmd string, args []string, stdout io.Writer) error {
	switch cmd {
	case "put":
		return ok(stdout, s.Put(ctx, args[0], []byte(args[1])))
	case "append":
		return ok(stdout, s.Append(ctx, args[0], []byte(args[1])))
	case "delete":
		return ok(stdout, s.Delete(ctx, args[0]))
	default: // get
		v, found, err := s.Get(ctx, args[0])
		if err != nil {
			return err
		}
		if !found {
			return errNotFound
		}
		fmt.Fprintf(stdout, "%s\n", v)
		return nil
	}
}

func ok(w io.Writer, err error) error {
	if err == nil {
		fmt.Fprintln(w, "OK")
	}
	return err
}

func keys(st client.NodeStatus) uint64 { return uint64(st.Keys) }

// printStatus prints one line per node of a cluster. What says how to fill
// the one column that differs between kinds of clusters, called title.
func printStatus(w io.Writer, statuses []client.NodeStatus, title string, what func(client.NodeStatus) uint64) {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintf(tw, "NODE\tROLE\tTERM\tLEADER\tCOMMIT\tAPPLIED\tSNAPSHOT\tLOG\t%s\tURL\n", title)
	for _, st := range statuses {
		if st.Err != nil {
			fmt.Fprintf(tw, "?\tDOWN\t-\t-\t-\t-\t-\t-\t-\t%s\n", st.URL)
			continue
		}
		role, leader := st.Role, "-"
		if role == "leader" {
			role = "LEADER"
		}
		if st.Leader != 0 {
			leader = fmt.Sprintf("n%d", st.Leader)
		}
		fmt.Fprintf(tw, "n%d\t%s\t%d\t%s\t%d\t%d\t%d\t%d\t%d\t%s\n",
			st.ID, role, st.Term, leader, st.Commit, st.Applied, st.SnapshotIndex, st.LogEntries, what(st), st.URL)
	}
	tw.Flush()
}

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}
