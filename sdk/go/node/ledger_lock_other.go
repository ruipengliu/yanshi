//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd && !windows

package node

import "os"

// Never fall back to lockless execution when no cross-process mutex primitive is available.
func lockFile(*os.File, bool) (bool, error) { return false, os.ErrInvalid }
func syncLedgerDir(string) error            { return os.ErrInvalid }
func replaceRecord(string, string) error    { return os.ErrInvalid }
