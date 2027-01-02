package node

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
)

var _ AtomicLedger = FileLedger{}
var _ AtomicLedger = (*MemLedger)(nil)

// The directory lock protects only brief file operations; during handler and authorization calls only the per-ID lock is held.
// Lock ownership is tracked by the OS, so crash recovery never guesses process liveness from timestamps.
func (l FileLedger) transaction(fn func() error) error {
	if err := os.MkdirAll(l.Dir, 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(l.Dir, ".ledger.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if _, err = lockFile(f, true); err != nil {
		return err
	}
	return fn()
}

func (l FileLedger) activePath(name string) string {
	sum := sha256.Sum256([]byte(name))
	return filepath.Join(l.Dir, ".active-"+hex.EncodeToString(sum[:]))
}

func (l FileLedger) tryBeginCall(id string) (func(), error) {
	p, err := l.path(id)
	if err != nil {
		return nil, err
	}
	lock := l.activePath(filepath.Base(p))
	var held *os.File
	err = l.transaction(func() error {
		f, err := os.OpenFile(lock, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return err
		}
		ok, err := lockFile(f, false)
		if err != nil || !ok {
			_ = f.Close()
			return err
		}
		held = f
		return nil
	})
	if err != nil || held == nil {
		return nil, err
	}
	return func() {
		// Close before unlinking under the directory lock so another process cannot lock a different inode at the same path.
		_ = l.transaction(func() error {
			_ = held.Close()
			held = nil
			return removeIfExists(lock)
		})
		if held != nil {
			_ = held.Close()
		}
	}, nil
}

// busy must be called under the directory lock; it also reclaims empty lock files left behind by crashed processes.
func (l FileLedger) busy(name string) (bool, error) {
	path := l.activePath(name)
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	ok, err := lockFile(f, false)
	_ = f.Close()
	if !ok || err != nil {
		return !ok, err
	}
	return false, removeIfExists(path)
}
