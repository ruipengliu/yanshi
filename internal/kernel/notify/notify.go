// Package notify 在需要 EndUser 注意、而他没有在看时，推送一条提醒：
// 待审批、待回答的提问、长 Run 结束。
//
// 规则：
//   - 有设备正把该 Session 显示在前台（在场记录 focused）时不推送：界面上已经能看到。
//   - 只推给一台设备：该 EndUser 最近在前台使用过、登记了推送的设备；推送失败时依次退到下一台。
//   - 推送内容只含种类与 ID，不含用户输入、模型输出或问题文字：推送经过第三方厂商通道，App 收到后再经连接取详情。
//
// 推送是尽力而为的：写入事件之后、推送之前进程崩溃，这条提醒就丢了；用户打开 App 时仍能从 Session 看到待办。
package notify

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// Kind 是提醒的种类。
type Kind string

const (
	Approval          Kind = "approval"
	Interaction       Kind = "interaction"
	ExecutionFinished Kind = "execution_finished"
)

// Notification 是一次需要 EndUser 注意的事情。
type Notification struct {
	Kind         Kind
	BusinessLine string
	EndUser      string
	SessionID    string
	ExecID       string
	// CallID 是待审批或待响应交互的 ID；ExecutionFinished 时为空。
	CallID string
	// Failed 在 ExecutionFinished 时表示 Execution 以失败结束。
	Failed bool
}

// Device 是登记了推送的设备。
type Device struct {
	BusinessLine string
	EndUser      string
	// DeviceID 是连接的 Hello.node_id。
	DeviceID string
	Label    string
	Kind     string
	// Platform 是推送通道，如 "apns"、"fcm" 或厂商名；Token 是该通道的设备令牌（敏感，不写日志）。
	Platform string
	Token    string
	// LastActive 是该设备最近一次在前台使用（聚焦 Session、提交输入、审批、回答）的时间。
	LastActive time.Time
}

// Registry 保存 EndUser 的推送设备。它是 EndUser 数据（不属于任何 Session），注销账号时删除。
type Registry interface {
	// Register 登记或更新设备的推送令牌与标签，不改变 LastActive（新登记的设备取 at）。
	Register(ctx context.Context, d *Device, at time.Time) error
	// Touch 把设备的 LastActive 推进到 at（只前进不后退）；未登记的设备忽略。
	Touch(ctx context.Context, businessLine, endUser, deviceID string, at time.Time) error
	// List 返回 EndUser 的推送设备，按 LastActive 从近到远（相同时按 DeviceID）。
	List(ctx context.Context, businessLine, endUser string) ([]*Device, error)
	// RejectToken 只撤销实际被拒绝的平台与令牌，保护同时更新的登记。
	RejectToken(ctx context.Context, rejected Device) error
	// Unregister 在用户退出登录时删除一台设备。
	Unregister(ctx context.Context, businessLine, endUser, deviceID string) error
	// DeleteEndUser 删除 EndUser 的全部推送设备（注销账号）。
	DeleteEndUser(ctx context.Context, businessLine, endUser string) error
}

// ErrInvalidToken 表示通道拒绝了令牌（应用已卸载、令牌过期）：该设备随之撤销登记。
var ErrInvalidToken = errors.New("notify: invalid push token")

// Message 是发给设备的推送，只含种类与 ID。
type Message struct {
	Kind      Kind   `json:"kind"`
	SessionID string `json:"session_id"`
	ExecID    string `json:"exec_id,omitempty"`
	CallID    string `json:"call_id,omitempty"`
	Failed    bool   `json:"failed,omitempty"`
}

// Pusher 经厂商通道把消息推到一台设备。
type Pusher interface {
	Push(ctx context.Context, d *Device, m Message) error
}

// LogPusher 只记录推送（开发与测试）。
type LogPusher struct{ Logger *slog.Logger }

func (p LogPusher) Push(_ context.Context, d *Device, m Message) error {
	if p.Logger != nil {
		p.Logger.Info("push (stub)", "kind", m.Kind)
	}
	return nil
}

// Outcome 是一次提醒的处理结果。
type Outcome string

const (
	Pushed     Outcome = "pushed"
	Watching   Outcome = "watching"  // 有设备正显示该 Session，不推送
	NoDevice   Outcome = "no_device" // 没有可用的推送设备
	PushFailed Outcome = "failed"    // 所有设备都推送失败
)

type Notifier struct {
	Deletions lifecycle.Deletions
	// MaxInFlight 限制后台提醒并发。提醒是尽力而为的，满载时保留会话中的待办，丢弃本次提醒。
	MaxInFlight int
	once        sync.Once
	slots       chan struct{}
	Registry    Registry
	Presence    presence.Store
	Pusher      Pusher
	Clock       clock.Clock
	Logger      *slog.Logger
	// Timeout 是一次提醒（含逐台重试）的上限，默认 10 秒。
	Timeout time.Duration
}

func (n *Notifier) log() *slog.Logger {
	if n.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return n.Logger
}

// Notify 在后台处理一次提醒，不阻塞调用方（Worker 的执行路径）。
func (n *Notifier) Notify(ctx context.Context, x Notification) {
	n.once.Do(func() {
		capacity := n.MaxInFlight
		if capacity <= 0 {
			capacity = 128
		}
		n.slots = make(chan struct{}, capacity)
	})
	select {
	case n.slots <- struct{}{}:
	default:
		metrics.PushDropped.WithLabelValues().Inc()
		return
	}
	timeout := n.Timeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	go func() {
		defer func() { <-n.slots }()
		defer cancel()
		if _, err := n.Deliver(ctx, x); err != nil {
			n.log().Warn("notification failed", "err_code", tracing.ErrorCode(err))
		}
	}()
}

// Deliver 同步处理一次提醒，返回结果（测试与模拟直接调用它）。
func (n *Notifier) Deliver(ctx context.Context, x Notification) (Outcome, error) {
	if n.Registry == nil || n.Pusher == nil || n.Deletions == nil || (n.Presence != nil && n.Clock == nil) {
		return "", errors.New("notify: incomplete delivery configuration")
	}
	if x.BusinessLine == "" || x.EndUser == "" || x.SessionID == "" || (x.Kind != Approval && x.Kind != Interaction && x.Kind != ExecutionFinished) {
		return "", errors.New("notify: invalid notification")
	}
	if n.Presence != nil {
		entries, _, err := n.Presence.List(ctx, x.SessionID, n.Clock.Now())
		if err != nil {
			return "", err
		}
		for _, e := range entries {
			if e.Focused {
				return Watching, nil
			}
		}
	}
	devices, err := n.Registry.List(ctx, x.BusinessLine, x.EndUser)
	if err != nil {
		return "", err
	}
	if len(devices) == 0 {
		return NoDevice, nil
	}
	m := Message{Kind: x.Kind, SessionID: x.SessionID, ExecID: x.ExecID, CallID: x.CallID, Failed: x.Failed}
	scope := lifecycle.Scope{SessionID: x.SessionID, BusinessLine: x.BusinessLine, EndUser: x.EndUser}
	for _, d := range devices {
		if d == nil || d.BusinessLine != x.BusinessLine || d.EndUser != x.EndUser {
			return "", errors.New("notify: device ownership mismatch")
		}
		// 设备列表可能先于注销或会话删除读取。每次发给下一台设备前都重新确认。
		if err := ctx.Err(); err != nil {
			return "", err
		}
		gone, err := lifecycle.Blocked(ctx, n.Deletions, scope)
		if err != nil {
			return "", err
		}
		if gone {
			return "", lifecycle.ErrGone
		}
		sent := *d
		err = n.Pusher.Push(ctx, &sent, m)
		if err == nil {
			n.log().Info("notification pushed", "kind", x.Kind)
			return Pushed, nil
		}
		if errors.Is(err, ErrInvalidToken) {
			if err := n.Registry.RejectToken(ctx, *d); err != nil {
				return "", err
			}
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		n.log().Warn("push failed, trying next device", "err_code", tracing.ErrorCode(err))
	}
	return PushFailed, nil
}

// RecentDevices 给出 EndUser 最近在前台使用的设备（设备歧义消解），按 EndUser 缓存
// TTL：它在每次经 HTTP 的提交时查询，不应给每个 Run 增加一次数据库读取。
type RecentDevices struct {
	Registry Registry
	TTL      time.Duration
	Clock    interface{ Now() time.Time }

	mu    sync.Mutex
	cache map[string]recentEntry
}

type recentEntry struct {
	label string
	at    time.Time
}

// recentCap 是缓存的 EndUser 数上限，满时清空。
const recentCap = 10_000

// Label 返回最近在前台使用的设备标签；不知道时返回空串（查询出错也是，歧义消解退到下一顺位）。
func (r *RecentDevices) Label(ctx context.Context, businessLine, endUser string) string {
	if r == nil || r.Registry == nil || r.Clock == nil {
		return ""
	}
	key, now := businessLine+"\x00"+endUser, r.Clock.Now()
	r.mu.Lock()
	if e, ok := r.cache[key]; ok && now.Sub(e.at) < r.TTL {
		r.mu.Unlock()
		return e.label
	}
	r.mu.Unlock()
	devices, err := r.Registry.List(ctx, businessLine, endUser)
	if err != nil {
		return ""
	}
	label, latest := "", time.Time{}
	for _, d := range devices {
		if d.LastActive.After(latest) {
			label, latest = d.Label, d.LastActive
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cache == nil || len(r.cache) >= recentCap {
		r.cache = map[string]recentEntry{}
	}
	r.cache[key] = recentEntry{label: label, at: now}
	return label
}
