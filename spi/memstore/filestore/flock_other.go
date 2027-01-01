//go:build !unix

package filestore

import "os"

func lockFileExclusive(*os.File) error              { return nil }
func lockFileSharedNonBlock(*os.File) (bool, error) { return true, nil }
func unlockFile(*os.File) error                     { return nil }
