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

// run starts the server and blocks until ctx is canceled (SIGINT or SIGTERM)
// or the HTTP server fails. On cancel it stops accepting requests, lets
// in-flight ones finish, then closes the write-ahead log.
func run(ctx context.Context, args []string, stderr io.Writer) error {
	flags := flag.NewFlagSet("quorum-server", flag.ContinueOnError)
	flags.SetOutput(stderr)
	dataDir := flags.String("data-dir", "data", "directory for the write-ahead log")
	addr := flags.String("addr", ":8080", "HTTP listen address (host:port)")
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

	logger := slog.New(slog.NewTextHandler(stderr, nil))

	srv, err := server.Open(server.Config{DataDir: *dataDir, Logger: logger})
	if err != nil {
		return err
	}
	defer srv.Close() // after a successful Shutdown this is a no-op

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
	// Tests parse this line to find the port when started with --addr :0.
	logger.Info("listening", "addr", ln.Addr().String(), "data_dir", *dataDir)

	serveErr := make(chan error, 1)
	go func() { serveErr <- httpServer.Serve(ln) }()

	select {
	case err := <-serveErr:
		return fmt.Errorf("serve: %w", err)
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
