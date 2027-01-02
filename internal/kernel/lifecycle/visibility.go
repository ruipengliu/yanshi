package lifecycle

import (
	"context"

	"github.com/ruipengliu/yanshi/spi/storage"
)

// Scope 是会话读写时需要核验的持久身份。用户归属必须取自已验证的 SessionCreated。
type Scope = storage.Scope

// SessionOnly 仅检查会话墓碑。用于底层日志、独立清理或已由路由层核验的异库用户。
func SessionOnly(sid string) Scope { return Scope{SessionID: sid} }

// Blocked 检查会话墓碑及注销屏障。注销不必等到逐条写完会话墓碑才生效。
// 同库可以合并检查。跨库时任何一个权威源不可用，都不能据此放行。
func Blocked(ctx context.Context, d TombstoneReader, scope Scope) (bool, error) {
	if d == nil {
		return false, nil
	}
	if err := scope.Validate(); err != nil {
		return false, err
	}
	return d.Blocked(ctx, scope)
}
