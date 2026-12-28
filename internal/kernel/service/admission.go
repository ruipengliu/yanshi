package service

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// ErrOverloaded 表示交互工作积压过高，新 Run 暂不接受（HTTP 503，带 Retry-After）。
var ErrOverloaded = tracing.NewError("overloaded", "overloaded: try again later")

// OverloadedError 带上建议的重试时刻。
type OverloadedError struct{ RetryAt time.Time }

func (e *OverloadedError) Error() string { return ErrOverloaded.Error() }
func (e *OverloadedError) Unwrap() error { return ErrOverloaded }

// Admission 决定是否接受新 Run。只拦新 Run：插话、带同一输入 ID 的重试、中断、
// 审批与回答都属于进行中的工作，照常接受，积压时它们的容量由此留出。
type Admission interface {
	Admit(ctx context.Context, businessLine string) error
}

// queueAdmission 仅使用会话里已经确认的归属。各网关沿用同一会话密钥，
// 通过独立用途前缀隔离幂等会话 ID。队列不保存用户原文，也不按路由槽位猜测用户身份。
func (s *Service) queueAdmission(line, user string) (workqueue.Admission, error) {
	a := workqueue.Admission{MaxReady: s.MaxReadyPerClass, MaxActivePerUser: s.MaxActivePerUser}
	if a.MaxActivePerUser > 0 {
		if len(s.SessionKeySecret) < 32 || line == "" || user == "" || strings.ContainsRune(line, 0) || strings.ContainsRune(user, 0) {
			return workqueue.Admission{}, errors.New("service: user admission requires a session key and valid session ownership")
		}
		mac := hmac.New(sha256.New, s.SessionKeySecret)
		_, _ = mac.Write([]byte("yanshi.queue-user.v1\x00" + line + "\x00" + user))
		a.UserTag = workqueue.UserTag(mac.Sum(nil))
	}
	return a, nil
}

// QueueAdmission 按交互工作的排队等待判定：业务线中等得最久的交互工作超过 MaxWait 时开始拒绝新 Run，
// 回落到 ResumeWait 以下才恢复（滞回：在阈值附近不来回切换）。等待取自队列的积压统计（workqueue.Stats），
// 本进程每 Refresh 至多查询一次。积压是排队时长的直接测量，不必另行估计处理速率。
type QueueAdmission struct {
	Stats               workqueue.Stats
	MaxWait, ResumeWait time.Duration
	// Refresh 默认 2 秒。
	Refresh time.Duration
	Clock   clock.Clock

	mu         sync.Mutex
	refreshing bool
	at         time.Time
	sampled    bool
	rejecting  map[string]bool
}

// refresh 是唯一的刷新者。快照发布后只读，慢查询和归并不占用互斥锁。
// 查询失败时沿用上次决定并保留刷新间隔，避免放行已积压的业务线或反复访问故障库。
func (a *QueueAdmission) refresh(ctx context.Context, previous map[string]bool) map[string]bool {
	next := previous
	defer func() {
		a.mu.Lock()
		a.at, a.sampled, a.refreshing = a.Clock.Now(), true, false
		a.rejecting = next
		a.mu.Unlock()
	}()
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	depths, err := a.Stats.Depths(dctx)
	if err != nil {
		return previous
	}
	resume := a.ResumeWait
	if resume <= 0 {
		resume = max(time.Nanosecond, a.MaxWait/2)
	}
	rejecting := make(map[string]bool)
	for _, d := range depths {
		bl := d.Class.BusinessLine
		if d.Class.Priority == workqueue.Interactive && (d.OldestWait > a.MaxWait || previous[bl] && d.OldestWait >= resume) {
			rejecting[bl] = true
		}
	}
	next = rejecting
	return next
}

func (a *QueueAdmission) Admit(ctx context.Context, businessLine string) error {
	if a == nil || a.MaxWait <= 0 {
		return nil
	}
	refresh := a.Refresh
	if refresh <= 0 {
		refresh = 2 * time.Second
	}
	a.mu.Lock()
	snapshot := a.rejecting
	needRefresh := !a.refreshing && (!a.sampled || a.Clock.Now().Sub(a.at) >= refresh)
	if needRefresh {
		a.refreshing = true
	}
	a.mu.Unlock()
	if needRefresh {
		snapshot = a.refresh(ctx, snapshot)
	}
	if snapshot[businessLine] {
		return overloaded(businessLine, a.Clock.Now(), refresh)
	}
	return nil
}

func overloaded(businessLine string, now time.Time, retry time.Duration) error {
	metrics.AdmissionRejections.WithLabelValues(businessLine).Inc()
	jitter := time.Duration(now.UnixNano()) % retry
	return &OverloadedError{RetryAt: now.Add(retry).Add(max(0, jitter))}
}
