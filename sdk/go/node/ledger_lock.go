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

// 目录锁只保护短暂的文件操作。处理器和授权请求期间只保留该编号自己的锁。
// 锁的所有权由系统维护，崩溃后无需用时间猜测旧进程是否存活。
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
		// 先在目录锁内关闭再删除，避免其他进程锁在同名的不同文件上。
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

// busy 只能在目录锁内调用，顺便回收崩溃进程遗留的空锁文件。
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
