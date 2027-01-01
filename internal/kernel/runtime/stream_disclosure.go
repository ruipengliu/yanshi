package runtime

import (
	"context"
	"errors"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

// errStreamBuffered 用于从共享租约校验内部传递“改用缓冲”信号而不将此次决策视为允许流式发出。
var errStreamBuffered = errors.New("stream disclosure requires buffering")

type streamDisclosure struct {
	req       policy.DisclosureRequest
	evaluator *policy.Evaluator
	deletions lifecycle.TombstoneReader
	clock     clock.Clock
	lease     *policy.AuthorityLease
	buffered  bool
}

func (s *streamDisclosure) close() {
	if s.lease != nil {
		s.lease.Close()
		s.lease = nil
	}
}

func (s *streamDisclosure) allow(ctx context.Context) (bool, error) {
	if s.buffered {
		return false, nil
	}
	if s.lease == nil {
		// 先订阅再读，信号在权威查询等待期间到达也必须作用于当前帧。
		s.lease = policy.NewAuthorityLease(s.evaluator.WatchStream(ctx, s.req), s.clock, policy.DefaultStreamAuthorityLease)
	}
	err := s.lease.Check(ctx, func(ctx context.Context) (time.Time, error) {
		d, err := s.evaluator.AuthorizeDisclosure(ctx, s.req)
		if failure := decideCheckFailure(ctx, err, s.evaluator.IsUnavailable); failure != nil {
			return time.Time{}, failure
		}
		if err != nil || d.Decision != policy.Allow {
			return time.Time{}, policy.ErrDenied
		}
		if needsStreamBuffer(d.Labels) {
			s.buffered = true
			return time.Time{}, errStreamBuffered
		}
		// 即使回复没有来源标签，风控等待期间仍可能注销或删除。不能用空来源列表代替存活证明。
		scope := lifecycle.Scope{SessionID: s.req.SessionID, BusinessLine: s.req.BusinessLine, EndUser: s.req.EndUser}
		if gone, err := lifecycle.Blocked(ctx, s.deletions, scope); err != nil {
			return time.Time{}, err
		} else if gone {
			return time.Time{}, session.ErrGone
		}
		return earliestDisclosureExpiry(s.req), nil
	})
	if errors.Is(err, errStreamBuffered) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}
