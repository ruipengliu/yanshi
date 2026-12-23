package service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
)

// Call（全双工语音通话，ADR-0076）在日志中的记录：开始、每句话的转写、结束。
// 媒体流不进日志（ADR-0005）；中转媒体的是 internal/call，它经这里写日志，与其他写入走同一条路径。

// CallEnded.reason 的取值。
const (
	CallEndHangup        = "hangup"
	CallEndDisconnected  = "disconnected"
	CallEndProvider      = "provider"
	CallEndReplaced      = "replaced"
	CallEndSessionClosed = "session_closed"
	CallEndQuota         = "quota"
	CallEndError         = "error"
	CallEndGatewayLost   = "gateway_lost"
)

// MaxCallIDLen 是客户端生成的 Call ID 的长度上限。
const MaxCallIDLen = 128

func callEnded(id, reason string) *v2.Event {
	return &v2.Event{Payload: &v2.Event_CallEnded{CallEnded: &v2.CallEnded{CallId: id, Reason: reason}}}
}

type StartCallRequest struct {
	SessionID string
	CallID    string
	DeviceID  string
	// Model 是实时语音模型引用（provider/model），Voice 是音色。
	Model string
	Voice string
	// OpenMedia 在提交开始事实之前负责配额准入和打开媒体，失败时不会替换已有通话。
	OpenMedia func(streamID string) error
}

// CallStart 是记录下来的 Call 开始。
type CallStart struct {
	// State 是写入 CallStarted 之后的投影。中转进程从这里跟随日志：若重新加载，可能已经跨过此后的取代或关闭，
	// 永远看不到自己的结束。
	State *session.State
	// MeterID 是本次 Call 的计量标识（CallStarted 事件的 ID）：由服务端生成，客户端复用 Call ID 不会使用量
	// 因计量记录去重而丢失；也不含 Session ID（ADR-0019）。
	MeterID string
}

// StartCall 记录 Call 开始。Session 中已有进行中的 Call 时，旧的以 "replaced" 结束（同批写入）：
// 中转旧 Call 的进程可能已经崩溃，留下没有结束记录的 Call，新 Call 不能因此被永远挡住。
// 与新 Run 一样，配额用尽时拒绝（ADR-0019）。
func (s *Service) StartCall(ctx context.Context, req StartCallRequest) (*CallStart, error) {
	if req.CallID == "" || len(req.CallID) > MaxCallIDLen {
		return nil, fmt.Errorf("%w: call_id is required and at most %d bytes", ErrInvalid, MaxCallIDLen)
	}
	st, err := s.Load(ctx, req.SessionID)
	if err != nil {
		return nil, err
	}
	// 开始事件 ID 同时绑定租约、计量和媒体流。
	streamID, err := s.Store.IDs.ForSession("evt", req.SessionID)
	if err != nil {
		return nil, err
	}
	if req.OpenMedia != nil {
		if err := req.OpenMedia(streamID); err != nil {
			return nil, err
		}
	} else if err := s.CheckQuota(ctx, st, "call"); err != nil {
		return nil, err
	}
	started := &v2.Event{Id: streamID, Payload: &v2.Event_CallStarted{CallStarted: &v2.CallStarted{
		CallId: req.CallID, DeviceId: req.DeviceID, Model: req.Model, Voice: req.Voice}}}
	// 先登记租约，进程在 CallStarted 提交后立即崩溃时也能找到本次通话。
	// 开始事务的时限小于租约有效期，未提交的登记由扫描回收。
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if s.CallPresence != nil {
		ps := presence.Service{Store: s.CallPresence, Deletions: s.Deletions, Clock: s.Store.Clock}
		if err := ps.Put(ctx, &presence.Entry{SessionID: req.SessionID, ConnID: started.GetId(), DeviceID: req.DeviceID,
			Kind: presence.KindCall, Expires: s.Store.Clock.Now().Add(presence.TTL)}); err != nil {
			return nil, err
		}
	}
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		if st.Closed != nil {
			return session.Decision{}, fmt.Errorf("%w: session %s is closed", ErrConflict, req.SessionID)
		}
		var events []*v2.Event
		if c := st.ActiveCall; c != nil {
			if c.ID == req.CallID {
				return session.Decision{}, fmt.Errorf("%w: call %s already started", ErrConflict, req.CallID)
			}
			stream, facts, err := s.activeCallFacts(ctx, st)
			if err != nil {
				return session.Decision{}, err
			}
			if err := s.recoverCallTools(ctx, st, stream); err != nil {
				return session.Decision{}, err
			}
			events = conservativeCallEnd(st, stream, facts, CallEndReplaced)
		}
		if err := ctx.Err(); err != nil {
			return session.Decision{}, err
		}
		events = append(events, started)
		return session.Decision{Events: events, PreserveEventID: started}, nil
	})
	if err != nil {
		if errors.Is(err, ErrConflict) && s.CallPresence != nil {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer stop()
			err = errors.Join(err, s.CallPresence.Remove(cleanup, req.SessionID, streamID))
		}
		return nil, gone(req.SessionID, err)
	}
	if s.Index != nil {
		if err := s.Index.Touch(ctx, st.Created.GetEndUser(), req.SessionID, s.Store.Clock.Now()); err != nil {
			return nil, err
		}
	}
	return &CallStart{State: st, MeterID: started.GetId()}, nil
}

// CheckQuota 在 Session 的业务线或 EndUser 配额用尽时返回 usage.ExceededError（ADR-0019）。
// what 是指标中的拒绝来源（submit、call、speech）。新 Run 的检查见 admitRun，只拦新 Run、不拦插话。
func (s *Service) CheckQuota(ctx context.Context, st *session.State, what string) error {
	bl := st.Created.GetBusinessLine()
	if !s.Quotas.Enabled(bl) {
		return nil
	}
	p, err := s.Quotas.Check(ctx, bl, st.Created.GetEndUser(), s.Store.Clock.Now())
	if err != nil {
		return err
	}
	if p != nil {
		metrics.QuotaRejections.WithLabelValues(p.Scope, what).Inc()
		return &usage.ExceededError{Period: p}
	}
	return nil
}

// AppendTranscript 写入 Call 中一句话的转写。写入前做内容安全检查（用户的话按输入、助手的话按输出，ADR-0021）：
// 违规返回 moderation.ErrRejected、服务不可用返回 ErrUnavailable，都不写日志，由调用方中止这一轮。
// Call 已不在进行中（被新 Call 取代、Session 已关闭）时返回 ErrConflict，调用方应挂断。
func (s *Service) AppendTranscript(ctx context.Context, sessionID string, t *v2.CallTranscript) error {
	if !slices.Contains(session.CallRoles, t.GetRole()) {
		return fmt.Errorf("%w: role %q", ErrInvalid, t.GetRole())
	}
	if strings.TrimSpace(t.GetText()) == "" {
		return nil
	}
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	if err := s.moderate(ctx, moderation.ForTranscript(st.Created.GetBusinessLine(), st.SessionID, t.GetRole(), t.GetText())); err != nil {
		return err
	}
	return gone(sessionID, s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		if c := st.ActiveCall; st.Closed != nil || c == nil || c.ID != t.GetCallId() {
			return session.Decision{}, fmt.Errorf("%w: call %s is not active", ErrConflict, t.GetCallId())
		}
		return session.Decision{Events: []*v2.Event{{Payload: &v2.Event_CallTranscript{CallTranscript: t}}}}, nil
	}))
}

// EndCall 结束当前 Call。无法从媒体持有方取得证据时保守结清。
func (s *Service) EndCall(ctx context.Context, sessionID, callID, reason string) error {
	return s.endCall(ctx, sessionID, callID, "", reason, false)
}

// EndCallStream 结束已结清本地证据窗口的 Call，并按服务端流标识防止客户端复用 ID。
func (s *Service) EndCallStream(ctx context.Context, sessionID, callID, streamID, reason string, settled bool) error {
	err := s.endCall(ctx, sessionID, callID, streamID, reason, settled)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if s.CallPresence != nil {
		return s.CallPresence.Remove(ctx, sessionID, streamID)
	}
	return nil
}

func (s *Service) endCall(ctx context.Context, sessionID, callID, streamID, reason string, settled bool) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	return gone(sessionID, s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		if c := st.ActiveCall; st.Closed != nil || c == nil || callID != "" && c.ID != callID {
			return session.Decision{}, nil
		}
		stream, facts, err := s.activeCallFacts(ctx, st)
		if err != nil || streamID != "" && stream != streamID {
			return session.Decision{}, err
		}
		if err := s.recoverCallTools(ctx, st, stream); err != nil {
			return session.Decision{}, err
		}
		if settled {
			return session.Decision{Events: []*v2.Event{callEnded(st.ActiveCall.ID, reason)}}, nil
		}
		return session.Decision{Events: conservativeCallEnd(st, stream, facts, reason)}, nil
	}))
}

// 先接手已提交的事实。接受或结算写入会迫使结束事务按新修订重算。
func (s *Service) recoverCallTools(ctx context.Context, st *session.State, stream string) error {
	if !st.HasCallToolRequests() {
		return nil
	}
	if s.RecoverCallTools == nil {
		return ErrExecutionConfiguration
	}
	_, err := s.RecoverCallTools(ctx, st, stream)
	return err
}
