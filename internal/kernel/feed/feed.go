// Package feed 是一个 Session 对外的事件流：从日志续传的已提交事件，加上实时增量。
// HTTP 的 SSE 与 Connection 上的订阅共用它，二者语义一致。
package feed

import (
	"context"
	"reflect"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// waitRetryMin 与 waitRetryMax 是日志等待出错后重试的退避范围。
var waitRetryMin, waitRetryMax = 500 * time.Millisecond, 5 * time.Second

const feedPageSize = 256

// ErrDeleted 表示 Session 在订阅期间被删除。
var ErrDeleted = tracing.NewError("feed_deleted", "feed: session deleted")

// ErrLiveDisconnected 要求传输层结束连接，防止客户端在丢失停止信号后继续输出。
var ErrLiveDisconnected = tracing.NewError("feed_live_disconnected", "feed: live control disconnected")

// Sink 接收事件流。任一方法返回错误即结束 Stream。
type Sink interface {
	Event(e *v1.Event) error
	Delta(d live.Delta) error
	// Ping 在空闲时周期性调用，传输层借此保活。
	Ping() error
	// Flush 在一批消息之后调用。
	Flush() error
}

type Source struct {
	Log                 eventlog.Log
	Live                live.Bus
	Deletions           lifecycle.Deletions     // 非 nil 时删除后主动结束流
	IntegratedDeletions bool                    // 显式标记 Deletions 与 Log 同源，避免隐式鸭子类型探测
	WatchAuthority      policy.AuthorityWatcher // 非 nil 时在可信监听下复用短周期删除屏障租约
	Clock               clock.Clock             // 为 nil 时使用系统时钟
	PingInterval        time.Duration           // 默认 15 秒
	Hub                 *Hub                    // 非 nil 时本进程同 Session 共用一个读者
	Tracer              *tracing.Tracer
}

// Stream 推送 seq 大于 after 的公开已提交事件及实时增量。
func (s Source) Stream(ctx context.Context, st *session.State, after uint64, sink Sink) error {
	return s.stream(ctx, st, after, false, sink)
}

// StreamInteractions 供已授权的端侧订阅方显式选择 v1 交互视图。
func (s Source) StreamInteractions(ctx context.Context, st *session.State, after uint64, sink Sink) error {
	return s.stream(ctx, st, after, true, sink)
}

func (s Source) stream(ctx context.Context, st *session.State, after uint64, interactions bool, sink Sink) (streamErr error) {
	id := st.SessionID
	tracer := s.Tracer
	if tracer == nil && s.Hub != nil {
		tracer = s.Hub.Tracer
	}
	observing := tracer.Enabled()
	var trace streamTrace
	if observing {
		trace = streamTrace{tracer: tracer, session: id, seen: st.Seq}
		if a := st.Active(); a != nil && a.Status == session.ExecutionRunning {
			trace.start(a.ExecID, a.ExecEpoch, st.Seq)
		}
		defer func() { trace.finish(streamErr) }()
	}
	// 先订阅增量再读日志，避免两者之间的增量丢失。
	deltas, unsubscribe := s.Live.Subscribe(id)
	defer unsubscribe()

	// 返回前先取消、再等辅助 goroutine 退出：流结束后不留下仍在访问存储的 goroutine。
	var wg sync.WaitGroup
	defer wg.Wait()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var heads <-chan struct{}
	var batches <-chan []*v1.Event
	var lagged <-chan struct{}
	if s.Hub != nil {
		f, leave := s.Hub.join(id, min(after, st.Seq))
		defer leave()
		batches, lagged = f.batches, f.lagged
	} else {
		ch := make(chan struct{}, 1)
		from := after
		wg.Go(func() { waitHeads(ctx, s.Log, id, from, ch) })
		heads = ch
	}
	deleted := make(chan struct{})
	watcher, watching := s.Deletions.(lifecycle.Watcher)
	if watching {
		wg.Go(func() { waitDeleted(ctx, watcher, id, deleted) })
	}
	interval := s.PingInterval
	if interval == 0 {
		interval = 15 * time.Second
	}
	ping := time.NewTicker(interval)
	defer ping.Stop()

	stopped := func() error {
		select {
		case <-deleted:
			return ErrDeleted
		default:
			return ctx.Err()
		}
	}
	clk := s.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	scope := session.LifecycleScope(st)
	var authWatch policy.AuthorityWatch
	if s.WatchAuthority != nil && s.Deletions != nil {
		authWatch = s.WatchAuthority(ctx, scope.SessionID, scope.EndUser)
	}
	authLease := policy.NewAuthorityLease(authWatch, clk, policy.DefaultStreamAuthorityLease)
	defer authLease.Close()
	checkDelivery := func() error {
		if err := stopped(); err != nil {
			return err
		}
		if s.Deletions == nil {
			return nil
		}
		return authLease.Check(ctx, func(ctx context.Context) (time.Time, error) {
			if gone, err := lifecycle.Blocked(ctx, s.Deletions, scope); err != nil {
				return time.Time{}, err
			} else if gone {
				return time.Time{}, ErrDeleted
			}
			return time.Time{}, stopped()
		})
	}
	ds := newDrafts(st, deltas)
	ds.emit = func(d live.Delta) error {
		if err := checkDelivery(); err != nil {
			return err
		}
		if d.CancelStarted != nil && d.CancelID != "" {
			metrics.StreamCancelGateway.WithLabelValues("text").Observe(max(metrics.Since(*d.CancelStarted), 0))
		}
		counted := observing && trace.arrive(d)
		if err := sink.Delta(d); err != nil {
			return err
		}
		if counted {
			trace.count++
		}
		return nil
	}
	deliver := func(events []*v1.Event) error {
		for _, e := range events {
			if e.GetSeq() <= after {
				continue
			}
			if err := ds.before(e); err != nil {
				return err
			}
			event := Public(e)
			if event == nil && interactions {
				event = publicInteraction(e)
			}
			if event != nil {
				if err := checkDelivery(); err != nil {
					return err
				}
				if err := sink.Event(event); err != nil {
					return err
				}
			}
			if observing {
				trace.event(e)
			}
			after = e.GetSeq()
		}
		return ds.flush()
	}
	for read := true; ; {
		if read {
			for {
				if err := stopped(); err != nil {
					return err
				}
				events, err := eventlog.ReadPage(ctx, s.Log, id, after, feedPageSize)
				if err != nil {
					return err
				}
				if err := deliver(events); err != nil {
					return err
				}
				if len(events) < feedPageSize {
					break
				}
			}
			read = false
		}
		if err := sink.Flush(); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deleted:
			return ErrDeleted
		case <-ping.C:
			if s.Deletions != nil && !watching {
				if err := checkDelivery(); err != nil {
					return err
				}
			}
			if err := sink.Ping(); err != nil {
				return err
			}
		case <-heads:
			read = true
		case batch := <-batches:
			if batch[0].GetSeq() > after+1 {
				read = true
				continue
			}
			if err := deliver(batch); err != nil {
				return err
			}
		case <-lagged:
			read = true
		case d, ok := <-deltas:
			if !ok {
				if err := checkDelivery(); err != nil {
					return err
				}
				return ErrLiveDisconnected
			}
			if err := ds.write(d); err != nil {
				return err
			}
		}
	}
}

// Audience 指定事件投影的接收方。
type Audience string

const (
	AudienceEndUser               Audience = "end_user"
	AudienceEndUserInteractionsV1 Audience = "end_user_interactions_v1"
	AudienceInternal              Audience = "internal"
)

// Public 返回端侧可见的事件，被拒绝的事件返回 nil。
func Public(e *v1.Event) *v1.Event {
	pub, _ := Project(e, AudienceEndUser)
	return pub
}

// Project 按受众投影不可变事件。内部受众仅供可信调用方使用。
func Project(e *v1.Event, aud Audience) (*v1.Event, bool) {
	if e == nil {
		return nil, false
	}
	switch aud {
	case AudienceInternal:
		return e, true
	case AudienceEndUserInteractionsV1:
		if view := publicInteraction(e); view != nil {
			return view, true
		}
	case AudienceEndUser:
	default:
		return nil, false
	}

	// 新事件须显式加入白名单才可对端侧开放。
	payload := e.GetPayload()
	switch payload.(type) {
	case *v1.Event_SessionCreated, *v1.Event_TargetSwitched, *v1.Event_InputAccepted,
		*v1.Event_ExecutionStarted, *v1.Event_ExecutionSuspended, *v1.Event_ExecutionInterrupted,
		*v1.Event_ApprovalRequested, *v1.Event_ApprovalDecided, *v1.Event_SessionClosed,
		*v1.Event_EffectDispatched, *v1.Event_EffectCancelRequested, *v1.Event_ProposalAccepted:
	default:
		return nil, false
	}
	// 已知 oneof 包装类型都是指针，接口中的空指针也表示没有载荷。
	if reflect.ValueOf(payload).IsNil() {
		return nil, false
	}
	switch p := payload.(type) {
	case *v1.Event_ProposalAccepted:
		m, kind := p.ProposalAccepted, p.ProposalAccepted.GetControlKind()
		if m.GetExecId() == "" || (kind != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE &&
			kind != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL) {
			return nil, false
		}
		out := &v1.ProposalAccepted{ExecId: m.GetExecId(), ControlKind: kind, HasOutput: m.GetHasOutput()}
		if kind == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL {
			out.FailureCode = AuditCode(m.GetFailureCode())
		}
		return &v1.Event{Id: e.GetId(), SessionId: e.GetSessionId(), Seq: e.GetSeq(), Time: publicTime(e.GetTime()),
			Payload: &v1.Event_ProposalAccepted{ProposalAccepted: out}}, true
	case *v1.Event_EffectDispatched:
		m := p.EffectDispatched
		if m == nil || m.GetKind() != v1.EffectKind_EFFECT_KIND_OUTPUT || m.GetOutput() == nil {
			return nil, false
		}
		out := m.GetOutput()
		return &v1.Event{Id: e.GetId(), SessionId: e.GetSessionId(), Seq: e.GetSeq(), Time: publicTime(e.GetTime()),
			Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
				EffectId: m.GetEffectId(), Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
				Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: out.GetExecId(), ProposalId: out.GetProposalId(), ParamsJson: slices.Clone(out.GetParamsJson())}},
			}}}, true
	case *v1.Event_EffectCancelRequested:
		m := p.EffectCancelRequested
		if m == nil || m.GetKind() != v1.EffectKind_EFFECT_KIND_OUTPUT {
			return nil, false
		}
		return &v1.Event{Id: e.GetId(), SessionId: e.GetSessionId(), Seq: e.GetSeq(), Time: publicTime(e.GetTime()),
			Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
				EffectId: m.GetEffectId(), Reason: AuditCode(m.GetReason()), Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
				ExecId: m.GetExecId(), ExecEpoch: m.GetExecEpoch(), ProposalId: m.GetProposalId(), Labels: slices.Clone(m.GetLabels()),
			}}}, true
	}

	// 信封仅供内部使用。二进制端侧通道也不得转发未知的顶层字段。
	if e.GetEnvelope() == nil && len(e.ProtoReflect().GetUnknown()) == 0 {
		return e, true
	}
	cp := proto.Clone(e).(*v1.Event)
	cp.Envelope = nil
	cp.ProtoReflect().SetUnknown(nil)
	return cp, true
}

func publicTime(stamped *timestamppb.Timestamp) *timestamppb.Timestamp {
	if stamped == nil || !stamped.IsValid() {
		return nil
	}
	return timestamppb.New(stamped.AsTime())
}

// publicInteraction 只披露经 L0 提交的交互状态控制字段。作用域、业务类型、响应主体和受控载荷均由权威路径持有。
func publicInteraction(e *v1.Event) *v1.Event {
	at := publicTime(e.GetTime())
	if p, ok := e.GetPayload().(*v1.Event_EffectDispatched); ok && p != nil {
		m := p.EffectDispatched
		inter := m.GetInteraction()
		if m.GetEffectId() == "" || m.GetKind() != v1.EffectKind_EFFECT_KIND_INTERACTION || inter == nil || inter.GetVersion() == 0 {
			return nil
		}
		return &v1.Event{Id: e.GetId(), SessionId: e.GetSessionId(), Seq: e.GetSeq(), Time: at,
			Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
				EffectId: m.GetEffectId(), Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
				Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{
					Version: inter.GetVersion(), Deadline: publicTime(inter.GetDeadline()),
				}},
			}}}
	}
	if p, ok := e.GetPayload().(*v1.Event_EffectEvidenceRecorded); ok && p != nil {
		m := p.EffectEvidenceRecorded
		if m.GetEffectId() == "" || m.GetKind() != v1.EffectKind_EFFECT_KIND_INTERACTION || m.GetInteractionVersion() == 0 {
			return nil
		}
		return &v1.Event{Id: e.GetId(), SessionId: e.GetSessionId(), Seq: e.GetSeq(), Time: at,
			Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId: m.GetEffectId(), Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
				InteractionVersion: m.GetInteractionVersion(), OutcomeKnowledge: m.GetOutcomeKnowledge(),
			}}}
	}
	return nil
}

func waitRetry(ctx context.Context, backoff time.Duration) time.Duration {
	select {
	case <-ctx.Done():
	case <-time.After(backoff):
	}
	return min(2*backoff, waitRetryMax)
}

func waitDeleted(ctx context.Context, w lifecycle.Watcher, id string, deleted chan<- struct{}) {
	backoff := waitRetryMin
	for ctx.Err() == nil {
		if w.WaitDeleted(ctx, id) == nil {
			close(deleted)
			return
		}
		backoff = waitRetry(ctx, backoff)
	}
}

// waitHeads 每当日志前进时向 heads 发合并通知，出错退避重试。
func waitHeads(ctx context.Context, log eventlog.Log, id string, after uint64, heads chan<- struct{}) {
	backoff := waitRetryMin
	for ctx.Err() == nil {
		head, err := log.Wait(ctx, id, after)
		if err != nil || head <= after {
			backoff = waitRetry(ctx, backoff)
			continue
		}
		backoff = waitRetryMin
		after = head
		select {
		case heads <- struct{}{}:
		default:
		}
	}
}
