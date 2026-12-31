package builtins

import (
	"context"
	"errors"
	"io"
	"strings"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/fsblob"
	"github.com/ruipengliu/yanshi/spi"
	spiblob "github.com/ruipengliu/yanshi/spi/blob"
)

// fsBlobFactory constructs the local filesystem artifact blob store.
func fsBlobFactory(_ context.Context, raw spi.RawConfig, _ spiblob.BuildOptions) (spiblob.Store, error) {
	var cfg FSBlobConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	dir := strings.TrimSpace(cfg.Dir)
	if dir == "" {
		dir = "data/artifacts"
	}
	return kernelBlobToSPI{s: fsblob.Store{Dir: dir}}, nil
}

type kernelBlobToSPI struct {
	s artifact.BlobStore
}

func (a kernelBlobToSPI) Put(ctx context.Context, key string, r io.Reader) error {
	return a.s.Put(ctx, key, r)
}

func (a kernelBlobToSPI) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	rc, err := a.s.Get(ctx, key)
	if errors.Is(err, artifact.ErrNotFound) {
		return nil, spiblob.ErrNotFound
	}
	return rc, err
}

func (a kernelBlobToSPI) Copy(ctx context.Context, src, dst string) error {
	err := a.s.Copy(ctx, src, dst)
	if errors.Is(err, artifact.ErrNotFound) {
		return spiblob.ErrNotFound
	}
	return err
}

func (a kernelBlobToSPI) Delete(ctx context.Context, key string) error {
	err := a.s.Delete(ctx, key)
	if errors.Is(err, artifact.ErrNotFound) {
		return spiblob.ErrNotFound
	}
	return err
}
