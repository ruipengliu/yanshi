// Package blob defines the public binary artifact object-storage SPI for Yanshi.
// Built-in implementations include local filesystem (fs) and S3-compatible (s3);
// company-cloud builds can register internal object stores (OSS/COS/GCS/etc.).
package blob

import (
	"context"
	"io"
	"log/slog"

	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/secrets"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// ErrNotFound indicates the requested blob key does not exist.
// It wraps storage.ErrNotFound so callers checking either sentinel match uniformly.
var ErrNotFound = spi.NewError("blob_not_found", "blob: object not found", storage.ErrNotFound)

// Store is the binary artifact storage contract.
type Store interface {
	Put(ctx context.Context, key string, r io.Reader) error
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	Copy(ctx context.Context, src, dst string) error
	Delete(ctx context.Context, key string) error
}

// Prober is an optional read-only connectivity check implemented by blob Stores
// for `yanshi doctor`. Implementations must never create or mutate objects and
// must never leak credentials or user data in errors.
type Prober interface {
	Probe(ctx context.Context) error
}

// BuildOptions supplies runtime context to a BlobStore Factory.
type BuildOptions struct {
	Production spi.ProductionMode
	Logger     *slog.Logger
	Secrets    secrets.SecretStore
}

// Factory constructs a blob Store from YAML strategies.blob configuration.
type Factory func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (Store, error)
