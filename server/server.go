package server

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/gopal089/quorum/kv"
	"github.com/gopal089/quorum/storage"
)

// WALFileName is the name of the write-ahead log inside the data directory.
const WALFileName = "quorum.wal"

var (
	// ErrClosed is returned for writes after Close.
	ErrClosed = errors.New("server: closed")

	// ErrStorage wraps a failure to make a write durable. The write was not
	// applied, and after a storage failure the server rejects all further
	// writes until it is restarted.
	ErrStorage = errors.New("server: storage failure")
)

// Config configures a Server.
type Config struct {
	// DataDir is the directory that holds the write-ahead log. It is
	// created if it does not exist.
	DataDir string
	// Logger receives startup and error logs. Nil discards them.
	Logger *slog.Logger
}

// Server is a single-node key-value store. Every write is appended to the
// write-ahead log and fsynced before it is applied to the in-memory map and
// before the caller gets a reply, so an acknowledged write survives a crash.
// On Open the log is replayed to rebuild the map.
//
// A Server is safe for concurrent use.
type Server struct {
	log   *slog.Logger
	wal   *storage.WAL
	store *kv.Store

	// writeMu turns "append to the WAL, then apply" into one step, so the
	// order of records in the WAL is exactly the order writes were applied.
	// It also guards closed and walFailed.
	writeMu   sync.Mutex
	closed    bool
	walFailed bool

	closeOnce sync.Once
	closeErr  error
}

// Open creates the data directory if needed, opens its write-ahead log and
// replays it. It fails if another process already has the log open, or if a
// record in the log passes its checksum but is not a valid command (which
// would mean a bug or a log from an incompatible version, so guessing would
// be unsafe).
func Open(cfg Config) (*Server, error) {
	if cfg.DataDir == "" {
		return nil, errors.New("server: Config.DataDir is required")
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if err := ensureDir(cfg.DataDir); err != nil {
		return nil, err
	}

	path := filepath.Join(cfg.DataDir, WALFileName)
	wal, err := storage.Open(path)
	if err != nil {
		return nil, fmt.Errorf("server: %w", err)
	}

	start := time.Now()
	store, err := replay(wal)
	if err != nil {
		wal.Close()
		return nil, err
	}
	rec := wal.Recovery()
	if rec.TruncatedBytes > 0 {
		log.Warn("cut off damaged end of write-ahead log",
			"bytes", rec.TruncatedBytes, "reason", rec.Reason)
	}
	log.Info("replayed write-ahead log",
		"path", path, "records", rec.Records, "keys", store.Len(),
		"took", time.Since(start).Round(time.Microsecond))

	return &Server{log: log, wal: wal, store: store}, nil
}

// replay reads every record from wal and applies it to a new store.
func replay(wal *storage.WAL) (*kv.Store, error) {
	records, err := wal.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("server: %w", err)
	}
	store := kv.NewStore()
	for i, rec := range records {
		var cmd kv.Command
		if err := cmd.UnmarshalBinary(rec); err != nil {
			return nil, fmt.Errorf("server: replay WAL record %d: %w", i, err)
		}
		if _, err := store.Apply(cmd); err != nil {
			return nil, fmt.Errorf("server: replay WAL record %d: %w", i, err)
		}
	}
	return store, nil
}

// Put sets key to value. When it returns nil, the write is durable.
func (s *Server) Put(key string, value []byte) error {
	_, err := s.write(kv.Command{Op: kv.OpPut, Key: key, Value: value})
	return err
}

// Delete removes key. Deleting a missing key succeeds. When it returns nil,
// the delete is durable.
func (s *Server) Delete(key string) error {
	_, err := s.write(kv.Command{Op: kv.OpDelete, Key: key})
	return err
}

// Get returns the value of key and whether it exists. Reads come from memory
// and are not logged. Reads keep working after Close.
func (s *Server) Get(key string) (value []byte, found bool, err error) {
	res, err := s.store.Apply(kv.Command{Op: kv.OpGet, Key: key})
	if err != nil {
		return nil, false, err
	}
	return res.Value, res.Found, nil
}

// write makes cmd durable in the WAL, then applies it.
func (s *Server) write(cmd kv.Command) (kv.Result, error) {
	rec, err := cmd.MarshalBinary() // also validates cmd
	if err != nil {
		return kv.Result{}, err
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closed {
		return kv.Result{}, ErrClosed
	}

	// Step 1: write the command to the log and fsync. If the process dies
	// after this line, replay applies the command on the next start.
	if err := s.wal.Append(rec); err != nil {
		if !s.walFailed {
			s.walFailed = true
			s.log.Error("write-ahead log failed; rejecting writes until restart", "err", err)
		}
		return kv.Result{}, fmt.Errorf("%w: %w", ErrStorage, err)
	}

	// Step 2: apply it. Only now can readers see the new value, so nobody can
	// ever read a value that a crash could take back.
	res, err := s.store.Apply(cmd)
	if err != nil {
		// Unreachable: MarshalBinary validated cmd, and Apply only rejects
		// invalid commands.
		return kv.Result{}, fmt.Errorf("server: apply logged command: %w", err)
	}
	return res, nil
}

// Close waits for any in-flight write to finish, then closes the WAL. Later
// writes fail with ErrClosed. Calling Close more than once returns the first
// result.
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		s.closed = true
		s.closeErr = s.wal.Close()
	})
	return s.closeErr
}

// ensureDir creates dir if it does not exist and makes its directory entry
// durable by fsyncing the parent.
func ensureDir(dir string) error {
	_, err := os.Stat(dir)
	if err == nil {
		return nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("server: data dir: %w", err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("server: create data dir: %w", err)
	}
	if err := storage.SyncDir(filepath.Dir(filepath.Clean(dir))); err != nil {
		return fmt.Errorf("server: create data dir: %w", err)
	}
	return nil
}
