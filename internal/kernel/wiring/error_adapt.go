package wiring

import (
	"context"
	"errors"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// 将公开 spi/storage 哨兵错误统一映射为内核领域错误（保留底层 storage.Err* 错误链），
// 确保 memstore 与所有第三方存储驱动无需导入 internal/ 即可满足内核错误契约。

func adaptLogErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, storage.ErrConflict) && !errors.Is(err, eventlog.ErrConflict) && !errors.Is(err, effect.ErrConflict) {
		return errors.Join(eventlog.ErrConflict, err)
	}
	return err
}

func adaptEffectErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, storage.ErrProposalDigestConflict) && !errors.Is(err, effect.ErrProposalDigestConflict) {
		return errors.Join(effect.ErrProposalDigestConflict, err)
	}
	if errors.Is(err, storage.ErrConflict) && !errors.Is(err, effect.ErrConflict) && !errors.Is(err, eventlog.ErrConflict) {
		return errors.Join(effect.ErrConflict, err)
	}
	return err
}

func adaptInputIndexErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, storage.ErrNotReady) && !errors.Is(err, eventlog.ErrInputIndexNotReady) {
		return errors.Join(eventlog.ErrInputIndexNotReady, err)
	}
	if errors.Is(err, storage.ErrGap) && !errors.Is(err, eventlog.ErrInputIndexGap) {
		return errors.Join(eventlog.ErrInputIndexGap, err)
	}
	return err
}

func adaptInteractionErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, storage.ErrNotReady) && !errors.Is(err, eventlog.ErrInteractionIndexNotReady) {
		return errors.Join(eventlog.ErrInteractionIndexNotReady, err)
	}
	if errors.Is(err, storage.ErrGap) && !errors.Is(err, eventlog.ErrInteractionIndexGap) {
		return errors.Join(eventlog.ErrInteractionIndexGap, err)
	}
	return err
}

type adaptedLog struct {
	base eventlog.Log
}

func wrapLog(base eventlog.Log) eventlog.Log {
	if base == nil {
		return nil
	}
	if _, already := base.(adaptedLog); already {
		return base
	}
	return adaptedLog{base: base}
}

func (l adaptedLog) Append(ctx context.Context, scope storage.Scope, expectedSeq uint64, envelopes []storage.OutboxEnvelope, events ...*v1.Event) (uint64, error) {
	head, err := l.base.Append(ctx, scope, expectedSeq, envelopes, events...)
	return head, adaptLogErr(err)
}

func (l adaptedLog) Read(ctx context.Context, sessionID string, after uint64, limit int) ([]*v1.Event, error) {
	return l.base.Read(ctx, sessionID, after, limit)
}

func (l adaptedLog) Wait(ctx context.Context, sessionID string, after uint64) (uint64, error) {
	return l.base.Wait(ctx, sessionID, after)
}

func (l adaptedLog) Delete(ctx context.Context, sessionID string) error {
	return l.base.Delete(ctx, sessionID)
}

func (l adaptedLog) HeadHint(sessionID string) (uint64, bool) {
	if h, ok := l.base.(interface{ HeadHint(string) (uint64, bool) }); ok {
		return h.HeadHint(sessionID)
	}
	return 0, false
}

func (l adaptedLog) ReadCreations(ctx context.Context, ids []string) ([]*v1.Event, error) {
	if r, ok := l.base.(interface {
		ReadCreations(context.Context, []string) ([]*v1.Event, error)
	}); ok {
		rows, err := r.ReadCreations(ctx, ids)
		if errors.Is(err, storage.ErrGap) && !errors.Is(err, eventlog.ErrPruned) {
			return rows, errors.Join(eventlog.ErrPruned, err)
		}
		return rows, err
	}
	return nil, storage.ErrInvalidPage
}

func (l adaptedLog) LoadProjection(ctx context.Context, sessionID string, includeSnapshot, skipIfDeleted bool) (storage.LogProjection, error) {
	if p, ok := l.base.(storage.ProjectionLoader); ok {
		return p.LoadProjection(ctx, sessionID, includeSnapshot, skipIfDeleted)
	}
	events, err := l.base.Read(ctx, sessionID, 0, 0)
	if err != nil {
		return storage.LogProjection{}, err
	}
	return storage.LogProjection{Events: events}, nil
}

func (l adaptedLog) SyncProjection(ctx context.Context, scope storage.Scope, afterSeq uint64) (storage.LogProjectionDelta, error) {
	if p, ok := l.base.(storage.ProjectionLoader); ok {
		return p.SyncProjection(ctx, scope, afterSeq)
	}
	return storage.LogProjectionDelta{AnchorOK: false}, nil
}

func (l adaptedLog) CheckLiveHead(ctx context.Context, scope storage.Scope, expected uint64) (bool, error) {
	if r, ok := l.base.(storage.LiveHeadReader); ok {
		deleted, err := r.CheckLiveHead(ctx, scope, expected)
		return deleted, adaptLogErr(err)
	}
	headErr := eventlog.CheckHead(ctx, l.base, scope.SessionID, expected)
	return false, adaptLogErr(headErr)
}

func (l adaptedLog) Unwrap() eventlog.Log { return l.base }

type adaptedWaking struct {
	base eventlog.WakingLog
}

func wrapWaking(base eventlog.WakingLog) eventlog.WakingLog {
	if base == nil {
		return nil
	}
	if _, already := base.(adaptedWaking); already {
		return base
	}
	return adaptedWaking{base: base}
}

func (w adaptedWaking) AppendAndEnqueue(ctx context.Context, scope storage.Scope, expectedSeq uint64, wake storage.Wake, envelopes []storage.OutboxEnvelope, events ...*v1.Event) (uint64, error) {
	head, err := w.base.AppendAndEnqueue(ctx, scope, expectedSeq, wake, envelopes, events...)
	return head, adaptLogErr(err)
}

func (w adaptedWaking) Unwrap() eventlog.WakingLog { return w.base }

type adaptedEffects struct {
	base storage.EffectBackend
}

func wrapEffects(base storage.EffectBackend) storage.EffectBackend {
	if base == nil {
		return nil
	}
	if _, already := base.(adaptedEffects); already {
		return base
	}
	return adaptedEffects{base: base}
}

func (e adaptedEffects) Insert(ctx context.Context, row storage.Effect) error {
	return adaptEffectErr(e.base.Insert(ctx, row))
}

func (e adaptedEffects) Get(ctx context.Context, key storage.EffectKey) (storage.Effect, error) {
	return e.base.Get(ctx, key)
}

func (e adaptedEffects) GetReceipt(ctx context.Context, key storage.EffectKey, receiptID string) (storage.EffectReceipt, bool, error) {
	return e.base.GetReceipt(ctx, key, receiptID)
}

func (e adaptedEffects) Update(ctx context.Context, key storage.EffectKey, fn func(*storage.Effect, storage.PutEffectReceipt) error) (storage.Effect, error) {
	row, err := e.base.Update(ctx, key, fn)
	return row, adaptEffectErr(err)
}

func (e adaptedEffects) Claim(ctx context.Context, now, leaseUntil time.Time, limit int) ([]storage.Effect, error) {
	return e.base.Claim(ctx, now, leaseUntil, limit)
}

func (e adaptedEffects) ReconcileStats(ctx context.Context) (storage.EffectReconcileStats, error) {
	return e.base.ReconcileStats(ctx)
}

func (e adaptedEffects) GetProposalReceipt(ctx context.Context, sessionID, proposalID string) (storage.ProposalReceipt, error) {
	return e.base.GetProposalReceipt(ctx, sessionID, proposalID)
}

func (e adaptedEffects) PutProposalReceipt(ctx context.Context, receipt storage.ProposalReceipt) (storage.ProposalReceipt, error) {
	rec, err := e.base.PutProposalReceipt(ctx, receipt)
	return rec, adaptEffectErr(err)
}

func (e adaptedEffects) DeleteSession(ctx context.Context, sessionID string) error {
	return e.base.DeleteSession(ctx, sessionID)
}

func (e adaptedEffects) HasSession(ctx context.Context, sessionID string) (bool, error) {
	return e.base.HasSession(ctx, sessionID)
}

type adaptedInputIndex struct {
	base eventlog.InputIndexStore
}

func wrapInputIndex(base eventlog.InputIndexStore) eventlog.InputIndexStore {
	if base == nil {
		return nil
	}
	if _, already := base.(adaptedInputIndex); already {
		return base
	}
	return adaptedInputIndex{base: base}
}

func (i adaptedInputIndex) State(ctx context.Context, sessionID string) (storage.InputIndexState, error) {
	st, err := i.base.State(ctx, sessionID)
	return st, adaptInputIndexErr(err)
}

func (i adaptedInputIndex) Lookup(ctx context.Context, sessionID, inputID string, through uint64) ([]storage.InputAcceptance, error) {
	rows, err := i.base.Lookup(ctx, sessionID, inputID, through)
	return rows, adaptInputIndexErr(err)
}

func (i adaptedInputIndex) BackfillPage(ctx context.Context, sessionID string, after uint64, events []*v1.Event) error {
	return adaptInputIndexErr(i.base.BackfillPage(ctx, sessionID, after, events))
}

func (i adaptedInputIndex) DeleteSession(ctx context.Context, sessionID string) error {
	return i.base.DeleteSession(ctx, sessionID)
}

func (i adaptedInputIndex) HasSession(ctx context.Context, sessionID string) (bool, error) {
	return i.base.HasSession(ctx, sessionID)
}

type adaptedInteractions struct {
	base eventlog.InteractionIndexStore
}

func wrapInteractions(base eventlog.InteractionIndexStore) eventlog.InteractionIndexStore {
	if base == nil {
		return nil
	}
	if _, already := base.(adaptedInteractions); already {
		return base
	}
	return adaptedInteractions{base: base}
}

func (i adaptedInteractions) Watermark(ctx context.Context, sessionID string) (uint64, error) {
	wm, err := i.base.Watermark(ctx, sessionID)
	return wm, adaptInteractionErr(err)
}

func (i adaptedInteractions) Lookup(ctx context.Context, sessionID, interactionID string, through uint64) (storage.InteractionRecord, error) {
	row, err := i.base.Lookup(ctx, sessionID, interactionID, through)
	return row, adaptInteractionErr(err)
}

func (i adaptedInteractions) BackfillPage(ctx context.Context, sessionID string, after uint64, events []*v1.Event) error {
	return adaptInteractionErr(i.base.BackfillPage(ctx, sessionID, after, events))
}

func (i adaptedInteractions) DeleteSession(ctx context.Context, sessionID string) error {
	return i.base.DeleteSession(ctx, sessionID)
}

func (i adaptedInteractions) HasSession(ctx context.Context, sessionID string) (bool, error) {
	return i.base.HasSession(ctx, sessionID)
}

type adaptedSessionView struct {
	storage.SessionView
}

func (v adaptedSessionView) GetEffect(ctx context.Context, effectID string) (storage.Effect, error) {
	row, err := v.SessionView.GetEffect(ctx, effectID)
	return row, adaptEffectErr(err)
}

func (v adaptedSessionView) LookupInteraction(ctx context.Context, interactionID string, throughSeq uint64) (storage.InteractionRecord, error) {
	row, err := v.SessionView.LookupInteraction(ctx, interactionID, throughSeq)
	return row, adaptInteractionErr(err)
}

func adaptCommitErr(commit storage.SessionCommit, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, storage.ErrProposalDigestConflict) && !errors.Is(err, effect.ErrProposalDigestConflict) {
		return errors.Join(effect.ErrProposalDigestConflict, err)
	}
	if errors.Is(err, storage.ErrConflict) && !errors.Is(err, eventlog.ErrConflict) && !errors.Is(err, effect.ErrConflict) {
		if len(commit.Events) > 0 {
			return errors.Join(eventlog.ErrConflict, err)
		}
		return errors.Join(effect.ErrConflict, err)
	}
	return err
}
