//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package storage

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// locksSupported reports whether lockFile really locks on this platform.
const locksSupported = true

// lockFile takes an exclusive, non-blocking flock on f. The kernel releases
// the lock when f is closed or the process exits, including on SIGKILL, so a
// crashed server never leaves a stale lock behind.
func lockFile(f *os.File) error {
	err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return ErrLocked
	}
	return err
}

// SyncDir fsyncs a directory so that entries created, renamed or removed in
// it survive a power failure. Fsyncing a file does not cover the directory
// entry that points to it.
func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		d.Close()
		return fmt.Errorf("sync %s: %w", dir, err)
	}
	return d.Close()
}
