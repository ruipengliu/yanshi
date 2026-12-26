//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd && !windows

package nodesdk

import "os"

// 没有跨进程互斥原语时，禁止退化成无锁执行。
func lockFile(*os.File, bool) (bool, error) { return false, os.ErrInvalid }
func syncLedgerDir(string) error            { return os.ErrInvalid }
func replaceRecord(string, string) error    { return os.ErrInvalid }
