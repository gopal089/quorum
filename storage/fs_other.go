//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd)

package storage

import "os"

// locksSupported reports whether lockFile really locks on this platform.
const locksSupported = false

// lockFile is a no-op on platforms without flock. Running two servers on the
// same data directory is not detected there.
func lockFile(*os.File) error { return nil }

// SyncDir is a no-op on platforms where directories cannot be fsynced (such
// as Windows, where metadata updates are journaled by the file system).
func SyncDir(string) error { return nil }
