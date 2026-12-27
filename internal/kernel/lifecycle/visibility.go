package lifecycle

import (
	"context"
	"errors"
)

// Scope 是会话读写时需要核验的持久身份。用户归属必须取自已验证的 SessionCreated。
type Scope struct {
	SessionID    string
	BusinessLine string
	EndUser      string
}

// SessionOnly 仅检查会话墓碑。用于底层日志、独立清理或已由路由层核验的异库用户。
func SessionOnly(sid string) Scope { return Scope{SessionID: sid} }

// Validate 保证分片路由前后不会仅凭一半身份查询注销屏障。
func (s Scope) Validate() error {
	if s.SessionID == "" || (s.BusinessLine == "") != (s.EndUser == "") {
		return errors.New("lifecycle: incomplete session scope")
	}
	return nil
}

// Blocked 检查会话墓碑及注销屏障。注销不必等到逐条写完会话墓碑才生效。
// 同库可以合并检查。跨库时任何一个权威源不可用，都不能据此放行。
func Blocked(ctx context.Context, d Deletions, scope Scope) (bool, error) {
	if d == nil {
		return false, nil
	}
	if combined, ok := d.(interface {
		Blocked(context.Context, Scope) (bool, error)
	}); ok {
		return combined.Blocked(ctx, scope)
	}
	if gone, err := Deleted(ctx, d, scope.SessionID); gone || err != nil {
		return gone, err
	}
	return EndUserDeleted(ctx, d, scope.BusinessLine, scope.EndUser)
}
