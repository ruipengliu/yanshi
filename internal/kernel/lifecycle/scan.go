package lifecycle

import (
	"context"

	"github.com/ruipengliu/yanshi/spi/storage"
)

// WithScanAfter attaches an exclusive session_id lower-bound cursor to ctx.
func WithScanAfter(ctx context.Context, after string) context.Context {
	return storage.WithScanAfter(ctx, after)
}

// ScanAfter returns the exclusive session_id cursor attached by WithScanAfter.
func ScanAfter(ctx context.Context) string {
	return storage.ScanAfter(ctx)
}
