//go:build !unix

package memstore

import "os"

func lockFileExclusive(*os.File) error              { return nil }
func lockFileSharedNonBlock(*os.File) (bool, error) { return true, nil }
func unlockFile(*os.File) error                     { return nil }
