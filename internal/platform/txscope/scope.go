// Package txscope 标记存储事务的有效范围。它只约束跨事务操作，
// 具体连接、可见性、互斥与回滚仍由各存储实现负责。
package txscope

import (
	"context"
	"errors"

	"github.com/ruipengliu/yanshi/spi/storage"
)

type key struct{}

var ErrInTransaction = errors.New("operation requires an independent storage context")

// Bind 供存储实现进入事务时使用。空会话标识表示未持有单会话提交权限。
func Bind(ctx context.Context, sessionID string) context.Context {
	return context.WithValue(ctx, key{}, sessionID)
}

// RequireOutside 禁止持有事务或单会话事务作用域时启动独立写入或调用外部策略。
func RequireOutside(ctx context.Context) error {
	if ctx != nil && (ctx.Value(key{}) != nil || storage.InSessionTx(ctx)) {
		return ErrInTransaction
	}
	return nil
}

// OwnsSession 只允许一次事务接收同一会话的完整变更。
func OwnsSession(ctx context.Context, sessionID string) bool {
	return sessionID != "" && ctx.Value(key{}) == sessionID
}
