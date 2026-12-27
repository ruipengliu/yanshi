package lifecycle

import "context"

// Scope 是待披露会话的持久身份，归属必须取自已验证的 SessionCreated。
type Scope struct {
	SessionID    string
	BusinessLine string
	EndUser      string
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
