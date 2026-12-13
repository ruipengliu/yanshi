package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/effect"
	"yanshi/internal/lifecycle"
	"yanshi/internal/metrics"
	"yanshi/internal/node"
	"yanshi/internal/policy"
	"yanshi/internal/session"
	"yanshi/internal/tracing"
)

// 后台调用（ADR-0002，ADR-0035）：路由到设备的调用在设备离线超过宽限期后由 Worker 转入后台，
// Run 不再等它；委托调用超过目标 AgentDef 的 background_after 后同样转入后台（ADR-0058）。之后它以三种方式之一了结，每个后台调用至多一次：设备结果（NodeResult）、到期（ExpireBackground）、
// 用户取消（CancelBackground）。前两种作为一条输入送达，由模型向用户报告；取消只记下一条说明，不开启新 Run。

// backgroundInput 返回把后台调用的了结写成一条输入的事件：有活跃 Run 时并入它（Steered），否则开启新 Run（RunRequested，
// 当前版本已撤回时同批写 AgentSwitched，ADR-0020）。活跃 Run 正在等用户回答提问时同样只是插话：结果不是用户的回答。
// 不经准入与配额检查：它不是新的交互请求，在入口拦下结果就丢了；新 Run 在调用模型之前由 Worker 的配额检查挂起。
// 设备内容不做内容安全检查，与调用结果一致。
func (s *Service) backgroundInput(st *session.State, r *v1.BackgroundResult) (events []*v1.Event, newRun bool) {
	input := []*v1.ContentBlock{{Kind: &v1.ContentBlock_BackgroundResult{BackgroundResult: r}}}
	if a := st.Active(); a != nil {
		return []*v1.Event{{Payload: &v1.Event_Steered{Steered: &v1.Steered{RunId: a.ID, Input: input}}}}, false
	}
	if to, ok := s.Agents.Replacement(st.Agent); ok {
		events = append(events, &v1.Event{Payload: &v1.Event_AgentSwitched{AgentSwitched: &v1.AgentSwitched{
			From: st.Agent, To: to, Reason: "withdrawn"}}})
	}
	events = append(events, &v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{
		RunId: "run_" + s.Store.IDs(), Input: input}}})
	return events, true
}

// NodeResult 写入设备返回的路由调用结果（网关），并在同一事务中唤醒 Session。看着投影决定写什么：
//   - 调用仍在 Run 中等待：该调用的结果（ToolResult，attempt = 0）；
//   - 调用已转入后台、尚未了结：一条后台结果输入（BackgroundResult）；
//   - 否则（已有结果、已到期或已取消、Run 已终态）：结果作废，返回 session.ErrInvalid。
//
// "Worker 转入后台"与"设备结果到达"的竞争由乐观并发解决：冲突后重新决定，结果总落在其中一处，且只落一次。
// Session 已删除时返回 session.ErrGone。
func (s *Service) NodeResult(ctx context.Context, sessionID, runID, callID string, content []*v1.ContentBlock, isErr bool) error {
	return s.NodeReceipt(ctx, sessionID, runID, &v1.InvokeResult{CallId: callID, Content: content, IsError: isErr})
}

// NodeReceipt 保留可选结果字段的存在性，在线和补传使用同一套证据判定。
func (s *Service) NodeReceipt(ctx context.Context, sessionID, runID string, res *v1.InvokeResult) error {
	callID, content, isErr := res.GetCallId(), res.GetContent(), res.GetIsError()
	if err := rejectPlatformOnly(content); err != nil {
		return err
	}
	if sid, effID, ok := ParseNodeEffectCallID(callID); ok && sid == sessionID && s.Effects != nil {
		if err := s.checkExecutionDeletion(ctx, sessionID); err != nil {
			if errors.Is(err, ErrNotFound) {
				return session.ErrGone
			}
			return err
		}
		row, err := s.Effects.Get(ctx, effect.Key{SessionID: sessionID, EffectID: effID})
		if err != nil {
			if errors.Is(err, effect.ErrNotFound) {
				return session.ErrInvalid
			}
			return err
		}
		return s.recordNodeEffectResult(ctx, row, row.Recipient, res)
	}
	return s.routedResult(ctx, sessionID, runID, callID, content, isErr, nil, true, nil)
}

// DelegationResult 写入委托的结果（子 Session 的 Worker 经 Delegator.Report），与 NodeResult 同样看着投影决定：父调用
// 仍在 Run 中等待时写结果，已转入后台、尚未了结时写一条后台结果输入（ADR-0058），否则作废（session.ErrInvalid）。
// copies 是交还给父 Session 的工件副本（ADR-0055），与结果在同一个决策中写入。内容是平台组装的子 Run 回复（含工件
// 副本的媒体块），不经 rejectPlatformOnly。labels 由受信委托路径随结果传给父 Session。
func (s *Service) DelegationResult(ctx context.Context, sessionID, runID, callID string, content []*v1.ContentBlock, isErr bool, copies []*v1.ArtifactCopied, labels ...string) error {
	return s.routedResult(ctx, sessionID, runID, callID, content, isErr, copies, false, labels)
}

func (s *Service) routedResult(ctx context.Context, sessionID, runID, callID string, content []*v1.ContentBlock, isErr bool, copies []*v1.ArtifactCopied, deviceTiming bool, labels []string) error {
	// 调用方持有跨度，只有提交成功的决策知道结果是写回 Run 还是作为后台输入送达。
	span := tracing.FromContext(ctx)
	if !span.Is(tracing.ToolResult) {
		span = nil
	}
	st, err := s.Store.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	if st.Created == nil {
		return session.ErrGone
	}
	if !deviceTiming && s.Effects != nil && st.DispatchedEffects[callID] {
		row, err := s.Effects.Get(ctx, effect.Key{SessionID: sessionID, EffectID: callID})
		if err != nil {
			return err
		}
		outcome := effect.Succeeded
		if isErr {
			outcome = effect.FailedConfirmed
		}
		// 子 Worker 接管可能重复报告同一终态。避免为同一回执再生成不同的工件引用。
		if row.AdapterID == effect.ChildExecutionAdapterID && row.OutcomeKnowledge == outcome {
			return nil
		}
		ref, sha, mediaType, artErr := s.StoreEffectResultArtifact(ctx, sessionID, row.EffectID, row.DeliveryNo, &v1.EffectResultBody{
			Content: content,
			IsError: isErr,
		})
		if artErr != nil {
			return artErr
		}
		var preEvents []*v1.Event
		for _, c := range copies {
			preEvents = append(preEvents, &v1.Event{Payload: &v1.Event_ArtifactCopied{ArtifactCopied: c}})
		}
		return s.recordEffectEvidenceWithEvents(ctx, effect.Evidence{
			Key:               row.Key,
			AdapterID:         row.AdapterID,
			Recipient:         row.Recipient,
			ParamsSHA256:      row.ParamsSHA256,
			DispatchEpoch:     row.DispatchEpoch,
			ReceiverReceiptID: "child:" + callID,
			Outcome:           outcome,
			EvidenceRef:       ref,
			EvidenceSHA256:    sha,
			EvidenceMediaType: mediaType,
			Labels:            labels,
		}, preEvents)
	}
	var prev, dispatched time.Time
	settled, newRun := false, false
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		settled, newRun = false, false
		if span != nil && deviceTiming {
			dispatched = node.ResultDispatchTime(st, runID, callID)
		}
		var events []*v1.Event
		for _, c := range copies {
			events = append(events, &v1.Event{Payload: &v1.Event_ArtifactCopied{ArtifactCopied: c}})
		}
		var envelope *v1.EventEnvelope
		if len(labels) != 0 {
			envelope = session.TaintEnvelope(st, policy.TaintContext{Labels: labels})
		}
		if bg := st.Background[callID]; bg != nil && st.Closed == nil {
			input, run := s.backgroundInput(st, &v1.BackgroundResult{CallId: callID, Capability: bg.Capability,
				Content: content, IsError: isErr, Reason: session.BackgroundReasonResult})
			input[len(input)-1].Envelope = envelope
			settled, newRun, prev = true, run, lastRunAt(st)
			return session.Decision{Events: append(events, input...), Wake: true}, nil
		}
		result := session.ExternalResult(runID, callID, content, isErr)
		result.Envelope = envelope
		return session.Decision{Events: append(events, result), Wake: true}, nil
	})
	if span != nil {
		span.ExtendStart(dispatched)
		if err == nil {
			switch {
			case settled:
				span.End(tracing.Backgrounded)
			case isErr:
				span.End(tracing.Failed)
			default:
				span.End(tracing.OK)
			}
		}
	}
	if err != nil || !settled {
		return err
	}
	metrics.BackgroundCalls.WithLabelValues("result").Inc()
	if !newRun {
		return nil
	}
	return s.touch(ctx, st.Created.GetEndUser(), sessionID, prev)
}

// ExpireBackground 了结到截止时间仍无结果的后台调用（Worker）：写入 reason = timeout 的后台结果输入，由模型告诉用户没有办成。
// 调用方先撤回投递（Inbox），再调用它：撤回之后设备的结果不再写入，二者不会都生效。调用已了结或尚未到期时不写入。
// st 随之同步。Worker 持有 Session 的租约、随后自己推进，所以不唤醒。
func (s *Service) ExpireBackground(ctx context.Context, st *session.State, callID string) error {
	var prev time.Time
	expired, newRun := false, false
	err := s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		expired, newRun = false, false
		bg := st.Background[callID]
		if bg == nil || st.Closed != nil || s.Store.Clock.Now().Before(bg.Deadline) {
			return session.Decision{}, nil
		}
		var events []*v1.Event
		events, newRun = s.backgroundInput(st, &v1.BackgroundResult{CallId: callID, Capability: bg.Capability,
			Reason: session.BackgroundReasonTimeout})
		expired, prev = true, lastRunAt(st)
		return session.Decision{Events: events}, nil
	})
	if err != nil || !expired {
		return err
	}
	metrics.BackgroundCalls.WithLabelValues("timeout").Inc()
	if !newRun {
		return nil
	}
	return s.touch(ctx, st.Created.GetEndUser(), st.SessionID, prev)
}

// CancelBackground 取消一个未了结的后台调用（用户经 HTTP 或 Connection）：先撤回投递，再写入 BackgroundCancelled。
// 不开启新 Run，不唤醒 Session：模型在之后的上下文中看到它已取消。已投递到设备的由网关发送 Cancel（尽力而为，与中断一致）。
// 调用已了结（已有结果、已到期或已取消）时返回 ErrConflict，不是后台调用时返回 ErrNotFound。
//
// 先撤回、后写入：写入失败时调用仍未了结，重试会再撤回一次；反过来，写入之后撤回之前崩溃，设备上线后仍会执行已取消的调用。
func (s *Service) CancelBackground(ctx context.Context, sessionID, callID, by string) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	if bg := st.Background[callID]; bg != nil && s.Nodes != nil {
		if err := s.Nodes.Cancel(ctx, st.Created.GetEndUser(), bg.NodeID, callID); err != nil {
			return err
		}
	}
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		bg := st.Background[callID]
		if bg == nil || st.Closed != nil {
			h, err := s.Store.HistoryCall(ctx, st, callID, "")
			if err != nil {
				return session.Decision{}, err
			}
			if h.Backgrounded {
				return session.Decision{}, fmt.Errorf("%w: background call %s is already settled", ErrConflict, callID)
			}
			return session.Decision{}, fmt.Errorf("%w: no background call %s", ErrNotFound, callID)
		}
		return session.Decision{Events: []*v1.Event{{Payload: &v1.Event_BackgroundCancelled{BackgroundCancelled: &v1.BackgroundCancelled{
			CallId: callID, Capability: bg.Capability, By: by}}}}}, nil
	})
	if err != nil {
		return gone(sessionID, err)
	}
	metrics.BackgroundCalls.WithLabelValues("cancelled").Inc()
	return nil
}

// touch 在开启新 Run 之后按 TouchEvery 分段更新索引中的最近输入时间（见 submit）；prev 是此前最近一个 Run 的请求时间。
func (s *Service) touch(ctx context.Context, endUser, sessionID string, prev time.Time) error {
	now := s.Store.Clock.Now()
	if s.Index == nil || (!prev.IsZero() && now.Truncate(lifecycle.TouchEvery).Equal(prev.Truncate(lifecycle.TouchEvery))) {
		return nil
	}
	return s.Index.Touch(ctx, endUser, sessionID, now)
}

// IsDropped 报告 NodeResult 的错误是否表示结果作废（调用已不在等待、Session 已删除），而不是存储故障。
func IsDropped(err error) bool {
	return errors.Is(err, session.ErrInvalid) || errors.Is(err, session.ErrGone)
}
