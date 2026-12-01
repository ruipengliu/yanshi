package memory

import (
	"context"
)

// OwnersList 供已验证的所有者管理入口使用。撤回同意后仍能查看与删除自己的数据。
func (s *Authority) OwnersList(ctx context.Context, line, user string, cat Category, history bool) ([]*Memory, error) {
	if blocked, err := s.ReadBlocked(ctx, line, user); err != nil || blocked {
		return nil, err
	}
	at := s.Clock.Now()
	if history {
		at = Everything
	}
	scope := Scope{BusinessLine: line}
	if cat != "" {
		scope.Categories = []Category{cat}
	}
	return s.Store.List(ctx, user, []Scope{scope}, at, 1<<20)
}

func (s *Authority) ListBySource(ctx context.Context, line, user string, sessions []string) ([]*Memory, error) {
	if blocked, err := s.ReadBlocked(ctx, line, user); err != nil || blocked {
		return nil, err
	}
	return s.Store.ListBySource(ctx, line, user, sessions, s.Clock.Now())
}

func (s *Authority) Forget(ctx context.Context, line, user, id string) error {
	return s.Store.ForgetChain(ctx, line, user, id)
}

// EraseCategory 清除撤回类别与曾以其他类别记录的同一历史链。
func (s *Authority) EraseCategory(ctx context.Context, line, user string, cat Category) (int, error) {
	return s.Store.EraseCategory(ctx, line, user, cat)
}
