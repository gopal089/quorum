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

flags:
`

func run(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("quorum-cli", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(stderr, usageText)
		fs.PrintDefaults()
	}
	servers := fs.String("servers", envOr("QUORUM_SERVERS", defaultServers), "comma-separated node URLs (also read from $QUORUM_SERVERS)")
	timeout := fs.Duration("timeout", 15*time.Second, "how long to keep retrying one command")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return errUsage
	}
	args = fs.Args()
	if len(args) == 0 {
		fs.Usage()
		return errUsage
	}
	c, err := client.New(client.Options{Servers: strings.Split(*servers, ","), Timeout: *timeout})
	if err != nil {
		return err
	}
	ctx := context.Background()

	cmd, rest := args[0], args[1:]
	want := map[string]int{"put": 2, "append": 2, "get": 1, "delete": 1, "status": 0, "leader": 0}
	n, known := want[cmd]
	if !known || len(rest) != n {
		if known {
			fmt.Fprintf(stderr, "%s takes %d argument(s)\n", cmd, n)
		} else {
			fmt.Fprintf(stderr, "unknown command %q\n", cmd)
		}
		fs.Usage()
		return errUsage
	}

	switch cmd {
	case "put":
		return ok(stdout, c.Put(ctx, rest[0], []byte(rest[1])))
	case "append":
		return ok(stdout, c.Append(ctx, rest[0], []byte(rest[1])))
	case "delete":
		return ok(stdout, c.Delete(ctx, rest[0]))
	case "get":
		v, found, err := c.Get(ctx, rest[0])
		if err != nil {
			return err
		}
		if !found {
			return errNotFound
		}
		fmt.Fprintf(stdout, "%s\n", v)
		return nil
	case "leader":
		st, err := c.Leader(ctx)
		if err != nil {
			return err
		}
		fmt.Fprintln(stdout, st.ID)
		return nil
	default: // status
		printStatus(stdout, c.Status(ctx))
		return nil
	}
}

func ok(w io.Writer, err error) error {
	if err == nil {
		fmt.Fprintln(w, "OK")
	}
	return err
}

// printStatus prints one line per node.
func printStatus(w io.Writer, statuses []client.NodeStatus) {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "NODE\tROLE\tTERM\tLEADER\tCOMMIT\tAPPLIED\tSNAPSHOT\tLOG\tKEYS\tURL")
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
			st.ID, role, st.Term, leader, st.Commit, st.Applied, st.SnapshotIndex, st.LogEntries, st.Keys, st.URL)
	}
	tw.Flush()
}

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}
