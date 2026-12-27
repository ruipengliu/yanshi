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

// 只允许同一代草稿在可靠订阅下短暂复用裁决。审批或来源先过期时立即失效。
const streamAuthorityLease = 2 * time.Second

type streamDisclosure struct {
	req               policy.DisclosureRequest
	evaluator         *policy.Evaluator
	deletions         lifecycle.Deletions
	clock             clock.Clock
	watch             policy.AuthorityWatch
	until             time.Time
	started, buffered bool
}

func (s *streamDisclosure) close() {
	if s.watch.Stop != nil {
		s.watch.Stop()
	}
	s.watch = policy.AuthorityWatch{}
}

func (s *streamDisclosure) allow(ctx context.Context) (bool, error) {
	if s.buffered {
		return false, nil
	}
	if !s.started {
		// 先订阅再读，信号在权威查询等待期间到达也必须作用于当前帧。
		s.watch = s.evaluator.WatchStream(ctx, s.req)
		s.started = true
	}
	watching := s.watch.Trusted && s.watch.Poll != nil
	if watching && s.clock.Now().Before(s.until) && !s.watch.Poll() {
		return true, nil
	}
	for range 2 {
		start := s.clock.Now()
		d, err := s.evaluator.AuthorizeDisclosure(ctx, s.req)
		if failure := decideCheckFailure(ctx, err); failure != nil {
			return false, failure
		}
		if err != nil || d.Decision != policy.Allow {
			return false, policy.ErrDenied
		}
		if needsStreamBuffer(d.Labels) {
			s.buffered = true
			return false, nil
		}
		// 即使回复没有来源标签，风控等待期间仍可能注销或删除。不能用空来源列表代替存活证明。
		scope := lifecycle.Scope{SessionID: s.req.SessionID, BusinessLine: s.req.BusinessLine, EndUser: s.req.EndUser}
		if gone, err := lifecycle.Blocked(ctx, s.deletions, scope); err != nil {
			return false, err
		} else if gone {
			return false, session.ErrGone
		}
		until := start.Add(streamAuthorityLease)
		if expiry := earliestDisclosureExpiry(s.req); !expiry.IsZero() && expiry.Before(until) {
			until = expiry
		}
		if watching && s.watch.Poll() {
			// 断链和撤回共用失效信号。丢弃这次裁决，之后逐帧直接核验。
			s.close()
			watching = false
			continue
		}
		if s.clock.Now().Before(until) {
			s.until = until
			return true, nil
		}
	}
	return false, errors.New("stream authorization expired during verification")
}
