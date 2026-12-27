package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// Hub 是网关的传输无关核心：所有方法同步执行，WebSocket 网关与模拟测试都通过它工作。
type Hub struct {
	KeysetInfo func() (sha256 string, generation uint64)
	Dir        Directory
	Inbox      Inbox
	// Store 须配置 Waking：Node 结果在写日志的同一事务中唤醒 Session。
	Store *session.Store
	// Results 非 nil 时由它写入 Node 结果（service.Service.NodeResult）：调用已转入后台时，结果是一条输入而不是调用的结果，
	// 开启新 Run 须遵循与提交输入相同的规则。为 nil 时只写入 Run 中等待的调用的结果。
	Results ResultWriter
	// LateResults 接收 Inbox 已撤下的调用结果。
	LateResults LateResultWriter
	// Queue 非 nil 时，Node 下线后唤醒 Run 中有调用在等它的 Session：Worker 据此在宽限期之后把调用转入后台，
	// 而不是等到调用的截止时间。
	Queue workqueue.Queue
	Auth  Authenticator
	Waker Waker
	// Deletions 非 nil 时，派发后复查删除记录，撤回属于已删除 Session 的调用。
	Deletions lifecycle.Deletions
	// Push 非 nil 时，Hello 中带推送令牌的连接登记为推送设备。
	Push   notify.Registry
	Clock  clock.Clock
	Logger *slog.Logger
	Tracer *tracing.Tracer
}

// registerPush 登记连接的推送令牌（如有）。
func (h *Hub) registerPush(ctx context.Context, hello *v2.Hello, id Identity, label string) error {
	if h.Push == nil || hello.GetPushToken() == "" {
		return nil
	}
	now := time.Now()
	if h.Clock != nil {
		now = h.Clock.Now()
	}
	// 登记结果未知时也复查，避免回包丢失后留下迟到的令牌。
	registerErr := h.Push.Register(ctx, &notify.Device{BusinessLine: id.BusinessLine, EndUser: id.EndUser, DeviceID: hello.GetNodeId(),
		Label: label, Kind: hello.GetKind(), Platform: hello.GetPushPlatform(), Token: hello.GetPushToken()}, now)
	withdraw := func(ctx context.Context, _ *lifecycle.EndUserTombstone) error {
		return h.Push.Unregister(ctx, id.BusinessLine, id.EndUser, hello.GetNodeId())
	}
	gone, err := lifecycle.RecheckEndUser(ctx, h.Deletions, id.BusinessLine, id.EndUser, withdraw)
	if gone {
		return errors.Join(ErrNotFound, err)
	}
	return errors.Join(registerErr, err)
}

// Withdrawn 报告刚写入的、属于 sessionID 的数据是否应撤回：Session 已有删除记录。
// 写入方"先写、后查"，Janitor"先记、后清"，二者无论如何交错，总有一方会清除它。
func Withdrawn(ctx context.Context, d lifecycle.Deletions, sessionID string) (bool, error) {
	if d == nil || sessionID == "" {
		return false, nil
	}
	return lifecycle.Deleted(ctx, d, sessionID)
}

// ResultWriter 写入设备返回的路由调用结果，并在同一事务中唤醒 Session。结果作废（调用已不在等待）时返回
// session.ErrInvalid，Session 已删除时返回 session.ErrGone。
type ResultWriter interface {
	NodeResult(ctx context.Context, sessionID, execID, callID string, content []*v2.ContentBlock, isErr bool) error
}

// LateResultWriter 处理设备补传的结果，负责核对结果归属并处理重复回执。
// 返回 nil、session.ErrGone 或 session.ErrInvalid 时网关可确认；其他错误会保留设备的重传机会。
type LateResultWriter interface {
	LateNodeResult(ctx context.Context, endUser, nodeID string, res *v2.InvokeResult) error
}

// Conn 是一条已认证的 Node 连接。
type Conn struct {
	DispatchSelection *v2.DispatchSelection
	NodeID            string
	Label             string
	BusinessLine      string
	EndUser           string
	// Expires 是接入凭证的到期时间，网关在此刻断开；零值表示不过期。
	Expires time.Time
	// ClientOnly 表示只作会话客户端，未登记为 Node。
	ClientOnly bool
	gen        uint64
}

func (h *Hub) log() *slog.Logger {
	if h.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return h.Logger
}

// Connect 认证并注册 Node。Hello.client_only 时只认证、不登记为 Node，返回的 Conn
// 不能用于 Disconnect。
func (h *Hub) Connect(ctx context.Context, hello *v2.Hello) (*Conn, error) {
	if hello.GetNodeId() == "" {
		return nil, errors.New("hello: node_id is required")
	}
	if Reserved(hello.GetNodeId()) {
		return nil, fmt.Errorf("hello: node_id %q is reserved", hello.GetNodeId())
	}
	if hello.GetClientOnly() {
		if len(hello.GetCapabilities()) > 0 {
			return nil, errors.New("hello: a client-only connection cannot declare capabilities")
		}
		id, err := h.Auth.Authenticate(ctx, hello)
		if err != nil {
			return nil, fmt.Errorf("authenticate: %w", err)
		}
		label := SanitizeLabel(hello.GetLabel())
		if err := h.registerPush(ctx, hello, id, label); err != nil {
			return nil, err
		}
		return &Conn{NodeID: hello.GetNodeId(), Label: label, BusinessLine: id.BusinessLine,
			EndUser: id.EndUser, Expires: id.Expires, ClientOnly: true}, nil
	}
	id, err := h.Auth.Authenticate(ctx, hello)
	if err != nil {
		return nil, fmt.Errorf("authenticate: %w", err)
	}
	for i, cs := range hello.GetCapabilities() {
		if cs.GetName() == "" {
			return nil, fmt.Errorf("hello: capabilities[%d].name is required", i)
		}
		if risk := cs.GetRisk(); risk != v2.Risk_RISK_LOW && risk != v2.Risk_RISK_HIGH {
			return nil, fmt.Errorf("hello: capabilities[%d].risk must be RISK_LOW or RISK_HIGH, got %d", i, risk)
		}
	}
	var selection *v2.DispatchSelection
	if f := hello.GetDispatchFeatures(); slices.Contains(f.GetSupportedVersions(), 1) && f.ApprovalProof && f.ExecutionProof && f.OnlineExecutionCheck {
		selection = &v2.DispatchSelection{Version: 1, ApprovalProof: true, ExecutionProof: true, OnlineExecutionCheck: true}
		if h.KeysetInfo != nil {
			selection.KeysetSha256, selection.KeysetGeneration = h.KeysetInfo()
			if selection.KeysetSha256 == "" {
				return nil, errors.New("node: keyset unavailable")
			}
		}
	}
	label, gen, err := h.Dir.Register(ctx, Info{
		DispatchSelection: selection,
		NodeID:            hello.GetNodeId(), Scope: Scope{BusinessLine: id.BusinessLine, EndUser: id.EndUser}, Label: hello.GetLabel(), Kind: hello.GetKind(),
		HostApp: hello.GetHostApp(), Capabilities: hello.GetCapabilities(),
	})
	registerErr := err
	// 即使登记报错也复查：存储可能已落盘，只是确认没有到达。
	withdraw := func(ctx context.Context, _ *lifecycle.EndUserTombstone) error {
		return h.DeleteEndUser(ctx, id.BusinessLine, id.EndUser)
	}
	gone, err := lifecycle.RecheckEndUser(ctx, h.Deletions, id.BusinessLine, id.EndUser, withdraw)
	if gone {
		return nil, errors.Join(ErrNotFound, err)
	}
	if registerErr != nil || err != nil {
		return nil, errors.Join(registerErr, err)
	}
	if err := h.registerPush(ctx, hello, id, label); err != nil {
		return nil, err
	}
	h.log().Info("node connected", "node", hello.GetNodeId(), "capabilities", len(hello.GetCapabilities()))
	return &Conn{NodeID: hello.GetNodeId(), Label: label, BusinessLine: id.BusinessLine, EndUser: id.EndUser,
		Expires: id.Expires, gen: gen, DispatchSelection: selection}, nil
}

func (h *Hub) Disconnect(ctx context.Context, c *Conn) {
	_ = h.Dir.SetOffline(ctx, c.EndUser, c.NodeID, c.gen)
	h.log().Info("node disconnected", "node", c.NodeID)
	if err := h.wakeWaiting(ctx, c.EndUser, c.NodeID); err != nil {
		h.log().Warn("wake on disconnect failed", "node", c.NodeID, "err_code", tracing.ErrorCode(err))
	}
}

// wakeWaiting 唤醒 Run 中有调用在等 nodeID 的 Session：调用在设备在线时派发，Run 挂起到调用的截止时间；设备
// 执行中途下线时，若不唤醒，Run 要等到截止时间才发现。醒来的 Worker 看到设备离线：未满宽限期就停放到宽限期结束，满了就
// 转入后台。已转入后台的调用不必唤醒：它的 Session 停放到后台截止时间，设备下线不改变什么。尽力而为：唤醒失败时
// Run 仍会在截止时间醒来。
func (h *Hub) wakeWaiting(ctx context.Context, endUser, nodeID string) error {
	if h.Queue == nil {
		return nil
	}
	pending, _, err := h.Inbox.PendingItems(ctx, endUser, nodeID)
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, inv := range pending {
		_, sid, _ := InboxItemMeta(inv)
		if sid == "" || seen[sid] {
			continue
		}
		seen[sid] = true
		st, err := h.Store.Load(ctx, sid)
		if err != nil {
			return err
		}
		if st.Created == nil || st.Created.GetEndUser() != endUser || st.Closed != nil || !awaits(st) {
			continue
		}
		if err := h.Queue.Enqueue(ctx, sid, st.WorkClass()); err != nil {
			return err
		}
		// 队列中的项属于 Session 数据：入队之后复查删除记录。
		if _, err := lifecycle.Recheck(ctx, h.Deletions, sid, func(ctx context.Context) error { return h.Queue.Remove(ctx, sid) }); err != nil {
			return err
		}
		metrics.DisconnectWakes.WithLabelValues().Inc()
		h.log().Info("session woken on node disconnect", "node", nodeID, "session", sid)
	}
	return nil
}

// awaits 报告 Session 当前是否有活跃执行等待结果。
func awaits(st *session.State) bool {
	return st != nil && st.Active() != nil
}

// Dispatch 把一次路由调用放入目标 Node 的 Inbox；Node 离线时尝试唤醒。
func (h *Hub) Dispatch(ctx context.Context, endUser, nodeID string, inv *v2.Invoke) error {
	if err := h.Inbox.Put(ctx, endUser, nodeID, inv); err != nil {
		return err
	}
	return h.afterDispatch(ctx, endUser, nodeID, inv.GetSessionId(), inv.GetCallId())
}

// DispatchControlled 只向已协商 v1 的设备派发，绝不回退到裸调用。
func (h *Hub) DispatchControlled(ctx context.Context, endUser, nodeID string, call *v2.ControlledInvoke) error {
	if call.GetCallId() == "" {
		return errors.New("node: missing call_id")
	}
	if err := v2.ValidateControlledDispatch(call.Dispatch); err != nil {
		return err
	}
	info, err := h.Dir.Get(ctx, endUser, nodeID)
	if err != nil {
		return err
	}
	if info.DispatchSelection.GetVersion() != 1 {
		return errors.New("node: controlled dispatch not negotiated")
	}
	item := &v2.InboxItem{Item: &v2.InboxItem_ControlledInvoke{ControlledInvoke: call}}
	if err := h.Inbox.PutItem(ctx, endUser, nodeID, item); err != nil {
		return err
	}
	return h.afterDispatch(ctx, endUser, nodeID, call.Dispatch.Command.SessionId, call.CallId)
}

func (h *Hub) afterDispatch(ctx context.Context, endUser, nodeID, sid, callID string) error {
	if gone, err := lifecycle.Recheck(ctx, h.Deletions, sid, func(ctx context.Context) error {
		_, err := h.Dir.Get(ctx, endUser, nodeID)
		if errors.Is(err, ErrNotFound) {
			return h.Inbox.RemoveAndDropEmptyVersion(ctx, endUser, nodeID, callID)
		}
		if err != nil {
			return err
		}
		return h.Inbox.Remove(ctx, endUser, nodeID, callID)
	}); err != nil || gone {
		return err
	}
	info, err := h.Dir.Get(ctx, endUser, nodeID)
	if errors.Is(err, ErrNotFound) {
		return errors.Join(err, h.Inbox.RemoveAndDropEmptyVersion(context.WithoutCancel(ctx), endUser, nodeID, callID))
	}
	if err != nil {
		return err
	}
	if !info.Online && h.Waker != nil {
		h.Waker.Wake(ctx, info)
	}
	return nil
}

// Cancel 撤回尚未完成的路由调用；已投递的由网关通知 Node 取消。
func (h *Hub) Cancel(ctx context.Context, endUser, nodeID, callID string) error {
	return h.Inbox.Remove(ctx, endUser, nodeID, callID)
}

// Result 把 Node 返回的结果写入日志并唤醒 Session。
// 返回 nil 时网关可发送 ResultAck，存储失败时设备应保留结果以便重传。
func (h *Hub) Result(ctx context.Context, endUser, nodeID string, res *v2.InvokeResult) error {
	pending, _, err := h.Inbox.PendingItems(ctx, endUser, nodeID)
	if err != nil {
		return err
	}
	var item *v2.InboxItem
	for _, p := range pending {
		if id, _, _ := InboxItemMeta(p); id == res.GetCallId() {
			item = p
			break
		}
	}
	if item == nil {
		if h.LateResults != nil {
			err := h.LateResults.LateNodeResult(ctx, endUser, nodeID, res)
			if !errors.Is(err, session.ErrGone) && !errors.Is(err, session.ErrInvalid) {
				return err
			}
		}
		return nil
	}
	id, sid, _ := InboxItemMeta(item)
	if item.GetForgetSession() != nil {
		return ErrConflict
	}
	execID := item.GetInvoke().GetExecId()
	if ci := item.GetControlledInvoke(); ci != nil {
		req, b := ci.Dispatch.Request, res.GetDispatchBinding()
		if b.GetEffectId() != req.EffectId || b.ParamsSha256 != req.ParamsSha256 || b.ExecutionJti == "" ||
			b.DispatchEpoch == 0 || b.DeliveryNo == 0 || b.DispatchEpoch > req.DispatchEpoch || (b.DispatchEpoch == req.DispatchEpoch && b.DeliveryNo > req.DeliveryNo) {
			return ErrConflict
		}
		execID = ci.Dispatch.Command.ExecId
	} else if res.GetDispatchBinding() != nil {
		return ErrConflict
	}
	if sid == "" {
		return h.Inbox.Remove(ctx, endUser, nodeID, id)
	}
	if err := h.commitResult(ctx, nodeID, sid, execID, id, res); err != nil {
		return err
	}
	return h.Inbox.Remove(ctx, endUser, nodeID, id)
}

// AckForget 确认设备已处理 ForgetSession 并从收件箱移除；同名条目的类型不符时返回 ErrConflict。
func (h *Hub) AckForget(ctx context.Context, endUser, nodeID, callID string) error {
	pending, _, err := h.Inbox.PendingItems(ctx, endUser, nodeID)
	if err != nil {
		return err
	}
	for _, p := range pending {
		if id, _, _ := InboxItemMeta(p); id == callID {
			if p.GetForgetSession() == nil {
				return ErrConflict
			}
			return h.Inbox.Remove(ctx, endUser, nodeID, callID)
		}
	}
	return nil
}

// commitResult 写入结果，并在同一事务中唤醒 Session（CommitAndWake）：写入之后、撤下 Inbox 之前崩溃时，
// 设备重发的结果因调用已完成而作废，Session 已经在队列中。
func (h *Hub) commitResult(ctx context.Context, nodeID, sid, execID, id string, res *v2.InvokeResult) error {
	var span *tracing.Span
	if h.Tracer.Enabled() {
		kind := tracing.Node
		if capname.IsSandboxNode(nodeID) {
			kind = tracing.Sandbox
		}
		span = h.Tracer.Start(tracing.ToolResult, tracing.Session(sid), tracing.Exec(execID),
			tracing.Call(id), tracing.Kind(kind))
		ctx = span.Context(ctx)
		defer span.End(tracing.Error)
	}
	var err error
	if writer, ok := h.Results.(interface {
		NodeReceipt(context.Context, string, string, *v2.InvokeResult) error
	}); ok {
		err = writer.NodeReceipt(ctx, sid, execID, res)
	} else if h.Results != nil && res.GetDispatchBinding() == nil {
		err = h.Results.NodeResult(ctx, sid, execID, id, res.GetContent(), res.GetIsError())
	} else {
		return errors.New("node result writer is not configured")
	}
	switch {
	case errors.Is(err, session.ErrGone):
		span.End(tracing.Lost)
		h.log().Info("node result dropped", "session", sid, "call", id, "reason", "session deleted")
		return nil
	case errors.Is(err, session.ErrInvalid):
		span.End(tracing.Lost)
		// 校验失败：执行已终态或效果已了结（超时、重复结果、取消），结果作废。
		h.log().Info("node result dropped", "session", sid, "call", id, "err_code", tracing.ErrorCode(err))
		return nil
	}
	if err == nil {
		if res.GetIsError() {
			span.End(tracing.Failed)
		} else {
			span.End(tracing.OK)
		}
	}
	// 存储故障：结果没有写入，或写入了而回包丢失。返回错误，调用方不确认、不撤下 Inbox，重连后设备从账本
	// 重新返回结果：没写入的这次写入，写入了的这次作废。
	return err
}

// ResultDispatchTime 保留追踪辅助签名；纯 v2 效果派发耗时由账本与追踪 span 自身记录。
func ResultDispatchTime(*session.State, string, string) time.Time {
	return time.Time{}
}

// LogWaker 只记录唤醒请求，不连接真实推送通道。
type LogWaker struct{ Logger *slog.Logger }

func (w LogWaker) Wake(_ context.Context, info *Info) {
	if w.Logger != nil {
		w.Logger.Info("wake offline node (push stub)", "node", info.NodeID)
	}
}

// DeleteEndUser 删除 EndUser 的全部 Node 登记（注销账号）。
func (h *Hub) DeleteEndUser(ctx context.Context, businessLine, endUser string) error {
	_, err := h.Dir.DeleteScope(ctx, Scope{BusinessLine: businessLine, EndUser: endUser})
	return err
}
