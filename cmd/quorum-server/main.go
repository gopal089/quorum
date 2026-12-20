package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/gopal089/quorum/server"
)

// errUsage means the command line was invalid. The flag package has already
// printed the problem and the usage text.
var errUsage = errors.New("usage error")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stderr)
	stop()
	switch {
	case err == nil:
	case errors.Is(err, errUsage):
		os.Exit(2)
	default:
		fmt.Fprintln(os.Stderr, "quorum-server:", err)
		os.Exit(1)
	}
}

// run starts one node and blocks until ctx is canceled (SIGINT or SIGTERM),
// the HTTP server fails, or the Raft node stops because continuing would be
// unsafe. On cancel it stops accepting requests, lets in-flight ones
// finish, then closes the node.
func run(ctx context.Context, args []string, stderr io.Writer) error {
	flags := flag.NewFlagSet("quorum-server", flag.ContinueOnError)
	flags.SetOutput(stderr)
	id := flags.Uint64("id", 1, "this node's ID (1, 2, 3, ...)")
	dataDir := flags.String("data-dir", "data", "directory for this node's Raft log")
	addr := flags.String("addr", ":8080", "HTTP listen address for clients")
	raftAddr := flags.String("raft-addr", "", "gRPC listen address for the other nodes (default: this node's address in -peers)")
	peers := flags.String("peers", "", "every node's Raft address, like 1=127.0.0.1:9081,2=127.0.0.1:9082 (empty: a one-node cluster)")
	clientURLs := flags.String("client-urls", "", "every node's client URL, for redirecting to the leader, like 1=http://127.0.0.1:8081,2=...")
	tick := flags.Duration("tick", server.DefaultTickInterval, "length of one Raft tick")
	snapshotEvery := flags.Uint64("snapshot-every", server.DefaultSnapshotEvery,
		"take a snapshot and discard the log it covers every this many applied entries")
	logReads := flags.Bool("log-reads", false, "send reads through the Raft log instead of answering them with ReadIndex")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return errUsage
	}
	if flags.NArg() > 0 {
		fmt.Fprintf(stderr, "unexpected arguments: %q\n", flags.Args())
		flags.Usage()
		return errUsage
	}
	peerMap, err := parseIDMap(*peers)
	if err != nil {
		return fmt.Errorf("-peers: %w", err)
	}
	urlMap, err := parseIDMap(*clientURLs)
	if err != nil {
		return fmt.Errorf("-client-urls: %w", err)
	}

	logger := slog.New(slog.NewTextHandler(stderr, nil))

	var raftLn net.Listener
	if len(peerMap) > 1 {
		listenOn := *raftAddr
		if listenOn == "" {
			listenOn = peerMap[*id]
		}
		if raftLn, err = net.Listen("tcp", listenOn); err != nil {
			return fmt.Errorf("listen for raft: %w", err)
		}
	}
	srv, err := server.Open(server.Config{
		ID: *id, DataDir: *dataDir, Peers: peerMap, ClientURLs: urlMap,
		RaftListener: raftLn, TickInterval: *tick, Logger: logger, SnapshotEvery: *snapshotEvery,
		LogReads: *logReads,
	})
	if err != nil {
		if raftLn != nil {
			raftLn.Close()
		}
		return err
	}
	defer srv.Close() // after a successful shutdown this is a no-op

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	httpServer := &http.Server{
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
	raftListening := ""
	if raftLn != nil {
		raftListening = raftLn.Addr().String()
	}
	// Tests parse this line to find the port when started with -addr :0.
	logger.Info("listening", "addr", ln.Addr().String(), "raft_addr", raftListening,
		"id", *id, "data_dir", *dataDir)

	serveErr := make(chan error, 1)
	go func() { serveErr <- httpServer.Serve(ln) }()

	select {
	case err := <-serveErr:
		return fmt.Errorf("serve: %w", err)
	case <-srv.Done():
		httpServer.Close()
		return fmt.Errorf("raft node stopped: %w", srv.Err())
	case <-ctx.Done():
	}

	logger.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	if err := srv.Close(); err != nil {
		return fmt.Errorf("close: %w", err)
	}
	logger.Info("stopped cleanly")
	return nil
}

// parseIDMap parses "1=a,2=b" into {1: "a", 2: "b"}. An empty string gives
// an empty map.
func parseIDMap(s string) (map[uint64]string, error) {
	out := make(map[uint64]string)
	if strings.TrimSpace(s) == "" {
		return out, nil
	}
	for _, part := range strings.Split(s, ",") {
		idText, value, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok || value == "" {
			return nil, fmt.Errorf("%q is not ID=value", part)
		}
		id, err := strconv.ParseUint(idText, 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("%q: the ID must be a number from 1 up", part)
		}
		if _, dup := out[id]; dup {
			return nil, fmt.Errorf("node %d is listed twice", id)
		}
		out[id] = value
	}
	return out, nil
}
