package wiring

import (
	"context"

	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// CheckScopeTombstone 同时核验会话与 EndUser 墓碑，命中时返回 effect.ErrDeleted。
func CheckScopeTombstone(ctx context.Context, d lifecycle.TombstoneReader, scope storage.Scope) error {
	if d == nil {
		return nil
	}
	blocked, err := lifecycle.Blocked(ctx, d, scope)
	if blocked {
		return effect.ErrDeleted
	}
	return err
}
