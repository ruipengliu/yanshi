package wiring

import (
	"context"
	"sync/atomic"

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

// GuardSessionTx 委托给公开契约 storage.GuardTx，为单会话事务内的 TxStores 施加统一作用域、
// 只读墓碑与生命周期约束，并透传公开可选单 RTT 快路径。
func GuardSessionTx(scope storage.Scope, closed *atomic.Bool, tx storage.TxStores, onInteractionWrite func()) storage.TxStores {
	return storage.GuardTx(scope, closed, tx, onInteractionWrite)
}
