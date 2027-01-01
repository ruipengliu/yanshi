// Package fsblob 是 artifact.BlobStore 的本地文件系统实现，用于单二进制模式。
package fsblob

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	spiblob "github.com/ruipengliu/yanshi/spi/blob"
)

type Store struct{ Dir string }

var (
	_ spiblob.Store  = Store{}
	_ spiblob.Prober = Store{}
)

// Probe 只读验证本地工件目录（或其最近已存在父目录）为可访问目录，不创建任何文件。
func (s Store) Probe(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir := strings.TrimSpace(s.Dir)
	if dir == "" {
		return errors.New("fsblob: empty directory")
	}
	cur := filepath.Clean(dir)
	for {
		fi, err := os.Stat(cur)
		if err == nil {
			if !fi.IsDir() {
				return errors.New("fsblob: configured path is not a directory")
			}
			f, oerr := os.Open(cur)
			if oerr != nil {
				return errors.New("fsblob: directory is not readable")
			}
			_ = f.Close()
			return nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return errors.New("fsblob: directory check failed")
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return errors.New("fsblob: parent directory not found")
		}
		cur = parent
	}
}

var safeSegment = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

func (s Store) path(key string) (string, error) {
	if key == "" || len(key) > 512 {
		return "", errors.New("fsblob: invalid key")
	}
	parts := strings.Split(key, "/")
	if len(parts) > 4 {
		return "", errors.New("fsblob: invalid key")
	}
	for _, seg := range parts {
		if seg == "." || seg == ".." || !safeSegment.MatchString(seg) {
			return "", errors.New("fsblob: invalid key")
		}
	}
	return filepath.Join(append([]string{s.Dir}, parts...)...), nil
}

func (s Store) Put(_ context.Context, key string, r io.Reader) error {
	p, err := s.path(key)
	if err != nil {
		return err
	}
	dir := filepath.Dir(p)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(f.Name()) }()
	if _, err := io.Copy(f, r); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), p)
}

func (s Store) Get(_ context.Context, key string) (io.ReadCloser, error) {
	p, err := s.path(key)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(p)
	if errors.Is(err, os.ErrNotExist) {
		return nil, spiblob.ErrNotFound
	}
	return f, err
}

func (s Store) Copy(ctx context.Context, src, dst string) error {
	rc, err := s.Get(ctx, src)
	if err != nil {
		return err
	}
	defer func() { _ = rc.Close() }()
	return s.Put(ctx, dst, rc) // 先写临时文件再改名：失败时不留下部分内容
}

func (s Store) Delete(_ context.Context, key string) error {
	p, err := s.path(key)
	if err != nil {
		return err
	}
	if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
