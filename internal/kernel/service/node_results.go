package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// NodeResult 写入设备返回的纯 v2 效果结果（网关）。
func (s *Service) NodeResult(ctx context.Context, sessionID, execID, callID string, content []*v2.ContentBlock, isErr bool) error {
	return s.NodeReceipt(ctx, sessionID, execID, &v2.InvokeResult{CallId: callID, Content: content, IsError: isErr})
}

// NodeReceipt 校验设备回传的效果归属，保留可选结果字段的存在性，在线与补传走同一证据路径。
func (s *Service) NodeReceipt(ctx context.Context, sessionID, _ string, res *v2.InvokeResult) error {
	if err := rejectPlatformOnly(res.GetContent()); err != nil {
		return fmt.Errorf("%w: %w", session.ErrInvalid, err)
	}
	sid, effID, ok := ParseNodeEffectCallID(res.GetCallId())
	if !ok || sid != sessionID || s.Effects == nil {
		return session.ErrInvalid
	}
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

// DelegationResult 将子 Session 执行终态作为 ChildExecutionAdapterID 效果证据写入父 Session。
// copies 是交还给父 Session 的工件副本，与结果在同一事务决策中写入；labels 由受信委托路径传递给父 Session。
func (s *Service) DelegationResult(ctx context.Context, sessionID, _, effectID string, content []*v2.ContentBlock, isErr bool, copies []*v2.ArtifactCopied, labels ...string) error {
	st, err := s.Store.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	if st.Created == nil {
		return session.ErrGone
	}
	if s.Effects == nil || !st.EffectStates.Get(effectID).Dispatched {
		return session.ErrInvalid
	}
	row, err := s.Effects.Get(ctx, effect.Key{SessionID: sessionID, EffectID: effectID})
	if err != nil {
		if errors.Is(err, effect.ErrNotFound) {
			return session.ErrInvalid
		}
		return err
	}
	if row.AdapterID != effect.ChildExecutionAdapterID {
		return session.ErrInvalid
	}
	outcome := effect.Succeeded
	if isErr {
		outcome = effect.FailedConfirmed
	}
	// 子 Worker 接管可能重复报告同一终态，避免为同一回执再生成不同的工件引用。
	if row.OutcomeKnowledge == outcome {
		return nil
	}
	ref, sha, mediaType, artErr := s.StoreEffectResultArtifact(ctx, sessionID, row.EffectID, row.DeliveryNo, &v2.EffectResultBody{
		Content: content,
		IsError: isErr,
	})
	if artErr != nil {
		return artErr
	}
	var preEvents []*v2.Event
	for _, c := range copies {
		preEvents = append(preEvents, &v2.Event{Payload: &v2.Event_ArtifactCopied{ArtifactCopied: c}})
	}
	return s.recordEffectEvidenceWithEvents(ctx, effect.Evidence{
		Key:               row.Key,
		AdapterID:         row.AdapterID,
		Recipient:         row.Recipient,
		ParamsSHA256:      row.ParamsSHA256,
		DispatchEpoch:     row.DispatchEpoch,
		ReceiverReceiptID: "child:" + effectID,
		Outcome:           outcome,
		EvidenceRef:       ref,
		EvidenceSHA256:    sha,
		EvidenceMediaType: mediaType,
		Labels:            labels,
	}, preEvents)
}

// touch 在开启新执行之后按 TouchEvery 分段更新索引中的最近输入时间；prev 是此前最近一次执行的请求时间。
func (s *Service) touch(ctx context.Context, endUser, sessionID string, prev time.Time) error {
	now := s.Store.Clock.Now()
	if s.Index == nil || (!prev.IsZero() && now.Truncate(lifecycle.TouchEvery).Equal(prev.Truncate(lifecycle.TouchEvery))) {
		return nil
	}
	return s.Index.Touch(ctx, endUser, sessionID, now)
}

// IsDropped 报告 NodeResult 的错误是否表示结果作废（效果已不在等待、Session 已删除），而不是存储故障。
func IsDropped(err error) bool {
	return errors.Is(err, session.ErrInvalid) || errors.Is(err, session.ErrGone)
}
