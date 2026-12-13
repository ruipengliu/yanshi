// Package feed 是一个 Session 对外的事件流：从日志续传的已提交事件，加上实时增量。
// HTTP 的 SSE 与 Connection 上的订阅（ADR-0024）共用它，二者语义一致。
package feed

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/eventlog"
	"yanshi/internal/lifecycle"
	"yanshi/internal/live"
	"yanshi/internal/metrics"
	"yanshi/internal/session"
	"yanshi/internal/tracing"
)

// waitRetryMin 与 waitRetryMax 是日志等待出错后重试的退避范围。
var waitRetryMin, waitRetryMax = 500 * time.Millisecond, 5 * time.Second

// ErrDeleted 表示 Session 在订阅期间被删除（ADR-0015）。
var ErrDeleted = errors.New("feed: session deleted")

// ErrLiveDisconnected 要求传输层结束连接，防止客户端在丢失停止信号后继续输出。
var ErrLiveDisconnected = errors.New("feed: live control disconnected")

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
	Log  eventlog.Log
	Live live.Bus
	// Deletions 非 nil 时，Session 被删除后流主动结束（删除后日志不再增长）：实现了 lifecycle.Watcher 的，
	// 等删除通知；否则借保活周期复查删除记录。
	Deletions lifecycle.Deletions
	// PingInterval 默认 15 秒。
	PingInterval time.Duration
	// Hub 非 nil 时，本进程同一 Session 的流共用一个读者（Hub）；否则每个流各自等待并读取日志。
	Hub *Hub
	// Tracer 为 nil 时可沿用共享 Hub 的追踪配置。
	Tracer *tracing.Tracer
}

// Stream 推送 seq 大于 after 的公开已提交事件，之后持续推送新事件与增量，直到 ctx 结束、
// Sink 返回错误或 Session 被删除（ErrDeleted）。st 是调用方已读到的投影，用来确定当前的执行进程。
func (s Source) Stream(ctx context.Context, st *session.State, after uint64, sink Sink) error {
	return s.stream(ctx, st, after, "", false, sink)
}

// StreamInteractions 供已经授权读取 Session 的端侧订阅方显式选择 v1 交互视图。
func (s Source) StreamInteractions(ctx context.Context, st *session.State, after uint64, sink Sink) error {
	return s.stream(ctx, st, after, "", true, sink)
}

// StreamCall 额外交付本次通话的工具事实，供持有媒体连接的中转方消费。
func (s Source) StreamCall(ctx context.Context, st *session.State, after uint64, streamID string, sink Sink) error {
	return s.stream(ctx, st, after, streamID, false, sink)
}

func (s Source) stream(ctx context.Context, st *session.State, after uint64, callStream string, interactions bool, sink Sink) (streamErr error) {
	id := st.SessionID
	tracer := s.Tracer
	if tracer == nil && s.Hub != nil {
		tracer = s.Hub.Tracer
	}
	observing := tracer.Enabled()
	var trace streamTrace
	if observing {
		trace = streamTrace{tracer: tracer, session: id, seen: st.Seq}
		if a := st.Active(); a != nil && a.Status == session.RunRunning {
			trace.start(a.ID, a.Attempt, st.Seq)
		}
		defer func() { trace.finish(streamErr) }()
	}
	// 先订阅增量再读日志，避免两者之间的增量丢失。增量总线支持跟随时，由本流告知当前执行进程
	// （投影中活跃 Run 的当前 Attempt，之后按读到的事件推进），总线不必再读一遍日志。
	var deltas <-chan live.Delta
	follow := func([]*v1.Event) {}
	if f, ok := s.Live.(live.Follower); ok {
		ch, setEndpoint, cancel := f.SubscribeFollowing(id)
		defer cancel()
		endpoint := ""
		if a := st.Active(); a != nil && a.Status == session.RunRunning {
			endpoint = a.LiveEndpoint
		}
		setEndpoint(endpoint)
		// 已读到 st.Seq 的投影；之后只按新读到的事件推进。
		seen := st.Seq
		deltas, follow = ch, func(events []*v1.Event) {
			var fresh []*v1.Event
			for _, e := range events {
				if e.GetSeq() > seen {
					fresh = append(fresh, e)
					seen = e.GetSeq()
				}
			}
			if len(fresh) > 0 {
				endpoint = live.Endpoint(endpoint, fresh)
				setEndpoint(endpoint)
			}
		}
	} else {
		ch, unsubscribe := s.Live.Subscribe(id)
		defer unsubscribe()
		deltas = ch
	}

	// 返回前先取消、再等辅助 goroutine 退出：流结束后不留下仍在访问存储的 goroutine。
	var wg sync.WaitGroup
	defer wg.Wait()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var heads <-chan struct{}
	var batches <-chan []*v1.Event
	var lagged <-chan struct{}
	if s.Hub != nil {
		// 共享读者以第一个订阅者的位置为起点。客户端给的游标不可信（可能超过日志末尾），超过投影位置时以投影为准：
		// 否则读者一直等到日志超过那个值，之后加入的订阅者都收不到新事件（评审 §11 问题 4）。本订阅者自己仍只推送
		// seq 大于 after 的事件。
		f, leave := s.Hub.join(id, min(after, st.Seq))
		defer leave()
		batches, lagged = f.batches, f.lagged
	} else {
		ch := make(chan struct{}, 1)
		from := after // 闭包不能引用之后会被改写的 after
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

	// 日志先抵达时也能封住已经发送的代次。执行进程发来的相同取消由 Gate 去重。
	type output struct {
		gate     live.Gate
		last     live.Delta
		attempt  uint32
		terminal bool
	}
	outputs := map[string]*output{}
	closed := st.Closed != nil
	lookup := func(run string) *output {
		if outputs[run] == nil {
			f := &output{}
			if r, ok := st.RunSummary(run); ok {
				f.attempt, f.terminal = r.Attempt, r.Status.Terminal() || r.Status == session.RunSuspended
			}
			outputs[run] = f
		}
		return outputs[run]
	}

	// 慢端写出期间可能收到删除通知，批内也要停止后续交付。
	stopped := func() error {
		select {
		case <-deleted:
			return ErrDeleted
		default:
			return ctx.Err()
		}
	}
	writeDelta := func(f *output, d live.Delta) error {
		if err := stopped(); err != nil {
			return err
		}
		if d.CancelID == "" && d.Generation != 0 && (closed || f.terminal || d.Attempt < f.attempt) {
			return nil
		}
		if !f.gate.Accept(d) {
			return nil
		}
		if d.CancelID == "" {
			f.last = d
			f.last.Text, f.last.Reasoning = "", ""
		} else if d.CancelStarted != nil {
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

	// 事件提交可先于 peer 到达。对本写口已输出的草稿重建相同的取消标识。
	cancelDraft := func(f *output, e *v1.Event, reason string) error {
		if f.last.Generation == 0 || f.last.End || f.last.AfterSeq >= e.GetSeq() {
			return nil
		}
		return writeDelta(f, f.last.Cancel(reason))
	}

	// deliver 推送 seq 大于 after 的事件（共享流的一批可能与已读到的重叠）。
	var callFacts map[string]*v1.StreamToolRequested
	if callStream != "" {
		callFacts = make(map[string]*v1.StreamToolRequested)
	}
	deliver := func(events []*v1.Event) error {
		var fresh []*v1.Event
		for _, e := range events {
			if e.GetSeq() <= after {
				continue
			}
			var err error
			if e.GetSeq() > st.Seq {
				switch p := e.GetPayload().(type) {
				case *v1.Event_AttemptStarted:
					f := lookup(p.AttemptStarted.GetRunId())
					attempt := p.AttemptStarted.GetAttempt()
					if f.last.Attempt < attempt {
						err = cancelDraft(f, e, "interrupted")
					}
					f.attempt, f.terminal = attempt, false
				case *v1.Event_RunSuspended:
					f := lookup(p.RunSuspended.GetRunId())
					f.terminal = true
					if p.RunSuspended.GetReason() == session.SuspendModeration {
						err = cancelDraft(f, e, "moderation")
					}
				case *v1.Event_ContentModerated:
					if p.ContentModerated.GetStage() == "output" {
						err = cancelDraft(lookup(p.ContentModerated.GetRunId()), e, "moderation")
					}
				case *v1.Event_RunCompleted:
					lookup(p.RunCompleted.GetRunId()).terminal = true
				case *v1.Event_RunFailed:
					lookup(p.RunFailed.GetRunId()).terminal = true
				case *v1.Event_RunInterrupted:
					f := lookup(p.RunInterrupted.GetRunId())
					f.terminal = true
					err = cancelDraft(f, e, "interrupted")
				case *v1.Event_SessionClosed:
					closed = true
				}
			}
			if err != nil {
				return err
			}
			event := Public(e)
			if event == nil && interactions {
				event = publicInteraction(e)
			}
			if callFacts != nil {
				cause := e.GetEnvelope().GetCausalEventId()
				if fact := e.GetStreamToolRequested(); fact.GetStreamId() == callStream {
					callFacts[e.GetId()] = fact
					event = e
				} else if receipt := e.GetStreamToolSettled(); receipt.GetStreamId() == callStream {
					for id, fact := range callFacts {
						if fact.GetGeneration() == receipt.GetGeneration() && fact.GetProviderToolCallId() == receipt.GetProviderToolCallId() {
							delete(callFacts, id)
							event = e
							break
						}
					}
				} else if _, tracked := callFacts[cause]; tracked && (e.GetRunRequested().GetFromCall() != "" ||
					e.GetSteered().GetFromCall() != "" || e.GetToolResult().GetFromCall() != "") {
					delete(callFacts, cause)
					event = e
				}
			}
			if event != nil {
				if err := stopped(); err != nil {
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
			fresh = append(fresh, e)
		}
		follow(fresh)
		return nil
	}
	// 只在日志前进时读日志：增量逐 token 到达，不应每个都引起一次读取。共享流只在开始时（补齐此前的事件）、
	// 批次不连续与跟不上时读日志。
	read := true
	for {
		if read {
			if err := stopped(); err != nil {
				return err
			}
			events, err := eventlog.ReadAll(ctx, s.Log, id, after)
			if err != nil {
				return err
			}
			if err := deliver(events); err != nil {
				return err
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
				if gone, _ := lifecycle.Deleted(ctx, s.Deletions, id); gone {
					return ErrDeleted
				}
			}
			if err := sink.Ping(); err != nil {
				return err
			}
		case <-heads:
			read = true
		case batch := <-batches:
			if batch[0].GetSeq() > after+1 {
				read = true // 加入之前的事件尚未读到
				continue
			}
			if err := deliver(batch); err != nil {
				return err
			}
		case <-lagged:
			read = true
		case d, ok := <-deltas:
			if !ok {
				if s.Deletions != nil {
					if gone, _ := lifecycle.Deleted(ctx, s.Deletions, id); gone {
						return ErrDeleted
					}
				}
				return ErrLiveDisconnected
			}
			if err := writeDelta(lookup(d.StreamKey()), d); err != nil {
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
	if pub != nil && legacyCardEvent(pub) {
		metrics.RecordLegacyPath(metrics.LegacyCardEvent)
	}
	return pub
}

func legacyCardEvent(e *v1.Event) bool {
	if e.GetToolResult().GetCardAction() != nil {
		return true
	}
	return slices.ContainsFunc(e.GetAssistantMessage().GetContent(), legacyCardBlock) ||
		slices.ContainsFunc(e.GetToolResult().GetContent(), legacyCardBlock) ||
		slices.ContainsFunc(e.GetRunRequested().GetInput(), legacyCardBlock) ||
		slices.ContainsFunc(e.GetSteered().GetInput(), legacyCardBlock)
}

func legacyCardBlock(block *v1.ContentBlock) bool {
	return block.GetCard() != nil || block.GetCardAction() != nil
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

	// 新事件须显式加入白名单才可对端侧开放（ADR-0073）。
	payload := e.GetPayload()
	switch payload.(type) {
	case *v1.Event_SessionCreated, *v1.Event_RunRequested, *v1.Event_Steered,
		*v1.Event_AttemptStarted, *v1.Event_AssistantMessage, *v1.Event_ToolCallStarted,
		*v1.Event_ToolResult, *v1.Event_RunCompleted, *v1.Event_RunFailed,
		*v1.Event_RunInterrupted, *v1.Event_RunSuspended, *v1.Event_ApprovalRequested,
		*v1.Event_ApprovalDecided, *v1.Event_ContextCompacted, *v1.Event_SessionClosed,
		*v1.Event_MemoryRecalled, *v1.Event_AgentSwitched, *v1.Event_ContentModerated,
		*v1.Event_CallStarted, *v1.Event_CallTranscript, *v1.Event_CallEnded,
		*v1.Event_DecisionMade, *v1.Event_BackgroundCancelled, *v1.Event_ScheduleCreated,
		*v1.Event_ScheduleCancelled, *v1.Event_ScheduleFired, *v1.Event_ScheduleSkipped,
		*v1.Event_ArtifactCopied, *v1.Event_StreamEvidenceRecorded,
		*v1.Event_OutputDelivered, *v1.Event_OutputBlocked:
	default:
		return nil, false
	}
	// 已知 oneof 包装类型都是指针，接口中的空指针也表示没有载荷。
	if reflect.ValueOf(payload).IsNil() {
		return nil, false
	}
	switch p := payload.(type) {
	case *v1.Event_StreamEvidenceRecorded:
		if p.StreamEvidenceRecorded == nil {
			return nil, false
		}
		return &v1.Event{Id: e.GetId(), SessionId: e.GetSessionId(), Seq: e.GetSeq(), Time: e.GetTime(),
			Payload: &v1.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: publicStreamEvidence(p.StreamEvidenceRecorded)}}, true
	case *v1.Event_OutputDelivered:
		if p.OutputDelivered == nil {
			return nil, false
		}
		m := p.OutputDelivered
		return &v1.Event{
			Id: e.GetId(), SessionId: e.GetSessionId(), Seq: e.GetSeq(), Time: e.GetTime(),
			Payload: &v1.Event_OutputDelivered{OutputDelivered: &v1.OutputDelivered{
				RunId: m.GetRunId(), ProposalId: m.GetProposalId(), EffectId: m.GetEffectId(),
				ParamsJson: slices.Clone(m.GetParamsJson()),
			}},
		}, true
	case *v1.Event_OutputBlocked:
		if p.OutputBlocked == nil {
			return nil, false
		}
		m := p.OutputBlocked
		return &v1.Event{
			Id: e.GetId(), SessionId: e.GetSessionId(), Seq: e.GetSeq(), Time: e.GetTime(),
			Payload: &v1.Event_OutputBlocked{OutputBlocked: &v1.OutputBlocked{
				RunId: m.GetRunId(), Attempt: m.GetAttempt(), ProposalId: m.GetProposalId(),
				EffectId: m.GetEffectId(), Reason: m.GetReason(), Labels: slices.Clone(m.GetLabels()),
			}},
		}, true
	}

	// 信封、进程地址与循环状态仅供内部使用。二进制端侧通道也不得转发未知的顶层字段。
	a, m := e.GetAttemptStarted(), e.GetAssistantMessage()
	if e.GetEnvelope() == nil && a.GetLiveEndpoint() == "" && len(m.GetLoopState()) == 0 &&
		m.GetLoopStateVersion() == "" && len(e.ProtoReflect().GetUnknown()) == 0 {
		return e, true
	}
	cp := proto.Clone(e).(*v1.Event)
	cp.Envelope = nil
	cp.ProtoReflect().SetUnknown(nil)
	if a := cp.GetAttemptStarted(); a != nil {
		a.LiveEndpoint = ""
	}
	if m := cp.GetAssistantMessage(); m != nil {
		m.LoopState, m.LoopStateVersion = nil, ""
	}
	return cp, true
}

// publicInteraction 只披露经 L0 提交的交互状态控制字段。作用域、业务类型、响应主体和受控载荷均由权威路径持有。
func publicInteraction(e *v1.Event) *v1.Event {
	var at *timestamppb.Timestamp
	if stamped := e.GetTime(); stamped != nil && stamped.IsValid() {
		at = timestamppb.New(stamped.AsTime())
	}
	if p, ok := e.GetPayload().(*v1.Event_InteractionOpened); ok && p != nil {
		m := p.InteractionOpened
		if m.GetInteractionId() == "" || m.GetVersion() == 0 {
			return nil
		}
		var deadline *timestamppb.Timestamp
		if d := m.GetDeadline(); d != nil && d.IsValid() {
			deadline = timestamppb.New(d.AsTime())
		}
		return &v1.Event{Id: e.GetId(), SessionId: e.GetSessionId(), Seq: e.GetSeq(), Time: at,
			Payload: &v1.Event_InteractionOpened{InteractionOpened: &v1.InteractionOpened{
				InteractionId: m.GetInteractionId(), Version: m.GetVersion(), Deadline: deadline,
			}}}
	}
	if p, ok := e.GetPayload().(*v1.Event_InteractionResponded); ok && p != nil {
		m := p.InteractionResponded
		if m.GetInteractionId() == "" || m.GetVersion() == 0 {
			return nil
		}
		return &v1.Event{Id: e.GetId(), SessionId: e.GetSessionId(), Seq: e.GetSeq(), Time: at,
			Payload: &v1.Event_InteractionResponded{InteractionResponded: &v1.InteractionResponded{
				InteractionId: m.GetInteractionId(), Version: m.GetVersion(),
			}}}
	}
	return nil
}

// publicStreamEvidence 只披露水位、范围及解释它们所需的元数据。受控引用和未知字段留在内部。
func publicStreamEvidence(m *v1.StreamEvidenceRecorded) *v1.StreamEvidenceRecorded {
	cp := &v1.StreamEvidenceRecorded{
		StreamId: m.GetStreamId(), Generation: m.GetGeneration(), TerminalId: m.GetTerminalId(),
		GeneratedThrough: m.GeneratedThrough, SentThrough: m.SentThrough, ReceivedThrough: m.ReceivedThrough,
		PlayedThrough: m.PlayedThrough, PossiblyPlayedThrough: m.PossiblyPlayedThrough,
		EvidenceVersion: m.GetEvidenceVersion(), PlaybackCapability: m.GetPlaybackCapability(), SampleRateHz: m.GetSampleRateHz(),
		EndReason: m.GetEndReason(), UpperUnknown: m.GetUpperUnknown(), HasReliableAlignment: m.GetHasReliableAlignment(),
	}
	for _, gap := range m.GetMissingChunks() {
		cp.MissingChunks = append(cp.MissingChunks, &v1.StreamSequenceRange{FromSeq: gap.GetFromSeq(), ThroughSeq: gap.GetThroughSeq()})
	}
	for _, segment := range m.GetConfirmedSegments() {
		cp.ConfirmedSegments = append(cp.ConfirmedSegments, &v1.ConfirmedStreamSegment{
			StartSample: segment.GetStartSample(), EndSample: segment.GetEndSample(),
		})
	}
	return cp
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

// waitHeads 每当日志前进时向 heads 发一个合并后的通知。等待出错（如数据库短暂不可用）时退避后重试：
// 它是流推进的唯一来源，退出会让连接看似健康、却再也收不到新事件。重试从同一位置等待，期间追加的事件不会漏掉。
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
