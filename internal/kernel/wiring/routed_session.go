package wiring

import (
	"context"
	"errors"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type routedLog struct{ r *storeRouter }

var _ eventlog.Log = routedLog{}

func (x routedLog) Append(ctx context.Context, scope lifecycle.Scope, expectedSeq uint64, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	// 异库在追加前后均核验。复查失败时事件可能已生效，调用方须重新同步，不能据此授权外发。
	head, blocked, err := withVisibleOwner(ctx, x.r, scope, func(ctx context.Context, s *Stores, local lifecycle.Scope) (uint64, bool, error) {
		head, err := s.Log.Append(ctx, local, expectedSeq, envelopes, events...)
		return head, false, err
	})
	if blocked {
		return 0, eventlog.ErrGone
	}
	return head, err
}

func (x routedLog) Read(ctx context.Context, sessionID string, after uint64, limit int) ([]*v2.Event, error) {
	return routeValue(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) ([]*v2.Event, error) {
		return s.Log.Read(ctx, sessionID, after, limit)
	})
}

func (x routedLog) Wait(ctx context.Context, sessionID string, after uint64) (uint64, error) {
	s, err := x.r.pick(ctx, shard.SessionData, sessionID)
	if err != nil {
		return 0, err
	}
	return s.Log.Wait(ctx, sessionID, after)
}

func (x routedLog) Delete(ctx context.Context, sessionID string) error {
	return routeErr(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) error {
		return s.Log.Delete(ctx, sessionID)
	})
}

func (x routedLog) CoversDeletions(deletions lifecycle.Deletions) bool {
	d, ok := deletions.(routedDeletions)
	if !ok || x.r != d.r || len(x.r.stores) == 0 {
		return false
	}
	for _, s := range x.r.stores {
		pl, ok := s.Log.(eventlog.DeletionGuard)
		if !ok || !pl.CoversDeletions(s.Deletions) {
			return false
		}
	}
	return true
}

func (x routedWakingWithQueue) CoversDeletions(deletions lifecycle.Deletions) bool {
	d, ok := deletions.(routedDeletions)
	if !ok || x.r != d.r || len(x.r.stores) == 0 {
		return false
	}
	for _, s := range x.r.stores {
		guard, ok := s.Waking.(eventlog.DeletionGuard)
		if !ok || !guard.CoversDeletions(s.Deletions) {
			return false
		}
	}
	return true
}

func (x routedLog) LoadProjection(ctx context.Context, sessionID string, includeSnapshot, skipIfDeleted bool) (eventlog.Projection, error) {
	return routeValue(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) (eventlog.Projection, error) {
		if pl, ok := s.Log.(eventlog.ProjectionLoader); ok {
			p, err := pl.LoadProjection(ctx, sessionID, includeSnapshot, skipIfDeleted)
			// 会话所在库不能为另一库的用户背书。路由失败时也应由上层按实际归属复查。
			if user := p.Live.EndUser; user != "" {
				if owner, pickErr := x.r.pick(ctx, shard.EndUser, user); pickErr != nil || owner != s {
					p.Live = lifecycle.Scope{SessionID: sessionID}
				}
			}
			return p, err
		}
		var snap *v2.SessionSnapshot
		var err error
		if includeSnapshot && s.Snapshots != nil {
			snap, err = s.Snapshots.Get(ctx, sessionID)
			if err != nil && !errors.Is(err, session.ErrSnapshotCorrupt) {
				return eventlog.Projection{}, err
			}
			if err != nil {
				snap = nil
			}
		}
		after := uint64(0)
		if snap != nil && snap.GetSessionId() == sessionID && snap.GetSeq() > 0 && snap.GetCreated() != nil {
			after = snap.GetSeq() - 1
		} else {
			snap = nil
		}
		events, err := eventlog.ReadAll(ctx, s.Log, sessionID, after)
		if err != nil {
			return eventlog.Projection{}, err
		}
		if snap != nil && (len(events) == 0 || events[0].GetSeq() != snap.GetSeq() || events[0].GetSessionId() != sessionID) {
			snap = nil
			events, err = eventlog.ReadAll(ctx, s.Log, sessionID, 0)
			if err != nil {
				return eventlog.Projection{}, err
			}
		} else if snap != nil {
			events = events[1:]
		}
		return eventlog.Projection{Snapshot: snap, Events: events}, nil
	})
}

func (x routedLog) CheckLiveHead(ctx context.Context, scope lifecycle.Scope, expected uint64) (bool, error) {
	_, blocked, err := withVisibleOwner(ctx, x.r, scope, func(ctx context.Context, s *Stores, local lifecycle.Scope) (struct{}, bool, error) {
		gone, err := eventlog.CheckLiveHead(ctx, s.Log, s.Deletions, local, expected)
		return struct{}{}, gone, err
	})
	return blocked, err
}

func (x routedLog) SyncProjection(ctx context.Context, scope lifecycle.Scope, afterSeq uint64) (eventlog.ProjectionDelta, error) {
	delta, blocked, err := withVisibleOwner(ctx, x.r, scope, func(ctx context.Context, s *Stores, local lifecycle.Scope) (eventlog.ProjectionDelta, bool, error) {
		if pl, ok := s.Log.(eventlog.ProjectionLoader); ok {
			delta, err := pl.SyncProjection(ctx, local, afterSeq)
			return delta, delta.Deleted, err
		}
		return eventlog.ProjectionDelta{}, false, nil
	})
	delta.Deleted = blocked
	return delta, err
}

type routedSnapshots struct{ r *storeRouter }

var _ session.Snapshots = routedSnapshots{}

func (x routedSnapshots) IntegratedWithLog(log eventlog.Log) bool {
	l, ok := log.(routedLog)
	if !ok || x.r != l.r || len(x.r.stores) == 0 {
		return false
	}
	for _, s := range x.r.stores {
		if !session.IntegratedSnapshots(s.Log, s.Snapshots) {
			return false
		}
	}
	return true
}

func (x routedSnapshots) Get(ctx context.Context, sessionID string) (*v2.SessionSnapshot, error) {
	return routeValue(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) (*v2.SessionSnapshot, error) {
		return s.Snapshots.Get(ctx, sessionID)
	})
}

func (x routedSnapshots) Delete(ctx context.Context, sessionID string) error {
	return routeErr(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) error {
		return s.Snapshots.Delete(ctx, sessionID)
	})
}

func (x routedSnapshots) Put(ctx context.Context, snap *v2.SessionSnapshot) error {
	return routeErr(ctx, x.r, shard.SessionData, snap.GetSessionId(), func(ctx context.Context, s *Stores) error {
		return s.Snapshots.Put(ctx, snap)
	})
}

type routedOutbox struct{ r *storeRouter }

var _ outbox.Store = routedOutbox{}

func (x routedOutbox) DeleteSession(ctx context.Context, sessionID string) error {
	return routeErr(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) error {
		return s.Outbox.DeleteSession(ctx, sessionID)
	})
}

type routedEffects struct{ r *storeRouter }

var _ effect.Effects = routedEffects{}

func (x routedEffects) HasSession(ctx context.Context, sid string) (bool, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (bool, error) {
		return s.Effects.HasSession(ctx, sid)
	})
}

func (x routedEffects) Create(ctx context.Context, e effect.Effect) (effect.Effect, error) {
	return routeValue(ctx, x.r, shard.SessionData, e.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, error) {
		return s.Effects.Create(ctx, e)
	})
}

func (x routedEffects) Get(ctx context.Context, key effect.Key) (effect.Effect, error) {
	return routeValue(ctx, x.r, shard.SessionData, key.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, error) {
		return s.Effects.Get(ctx, key)
	})
}

func (x routedEffects) Approve(ctx context.Context, key effect.Key, proof effect.VerifiedApproval) (effect.Effect, error) {
	return routeValue(ctx, x.r, shard.SessionData, key.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, error) {
		return s.Effects.Approve(ctx, key, proof)
	})
}

func (x routedEffects) MarkDispatchStarted(ctx context.Context, key effect.Key, d effect.Dispatch) (effect.Effect, error) {
	return routeValue(ctx, x.r, shard.SessionData, key.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, error) {
		return s.Effects.MarkDispatchStarted(ctx, key, d)
	})
}

func (x routedEffects) CompleteOutput(ctx context.Context, expected effect.Effect, proof effect.VerifiedApproval, receiptID string) (effect.Effect, error) {
	return routeValue(ctx, x.r, shard.SessionData, expected.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, error) {
		return s.Effects.CompleteOutput(ctx, expected, proof, receiptID)
	})
}

func (x routedEffects) ConsumeApproval(ctx context.Context, key effect.Key, proof effect.VerifiedApproval) error {
	return routeErr(ctx, x.r, shard.SessionData, key.SessionID, func(ctx context.Context, s *Stores) error {
		return s.Effects.ConsumeApproval(ctx, key, proof)
	})
}

func (x routedEffects) ConsumeExecution(ctx context.Context, key effect.Key, permit effect.VerifiedExecution) (effect.Effect, error) {
	return routeValue(ctx, x.r, shard.SessionData, key.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, error) {
		return s.Effects.ConsumeExecution(ctx, key, permit)
	})
}

func (x routedEffects) BumpAuthorizationEpoch(ctx context.Context, key effect.Key) (effect.Effect, error) {
	return routeValue(ctx, x.r, shard.SessionData, key.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, error) {
		return s.Effects.BumpAuthorizationEpoch(ctx, key)
	})
}

func (x routedEffects) RequestCancel(ctx context.Context, key effect.Key) (effect.Effect, error) {
	return routeValue(ctx, x.r, shard.SessionData, key.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, error) {
		return s.Effects.RequestCancel(ctx, key)
	})
}

func (x routedEffects) RecordEvidence(ctx context.Context, ev effect.Evidence) (effect.Effect, bool, error) {
	return routePair(ctx, x.r, shard.SessionData, ev.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, bool, error) {
		return s.Effects.RecordEvidence(ctx, ev)
	})
}

func (x routedEffects) FinishReconcile(ctx context.Context, key effect.Key, claim int64, next time.Time) (effect.Effect, error) {
	return routeValue(ctx, x.r, shard.SessionData, key.SessionID, func(ctx context.Context, s *Stores) (effect.Effect, error) {
		return s.Effects.FinishReconcile(ctx, key, claim, next)
	})
}

func (x routedEffects) DeleteSession(ctx context.Context, sid string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.Effects.DeleteSession(ctx, sid)
	})
}

type routedProposalReceipts struct{ r *storeRouter }

var _ effect.ProposalReceipts = routedProposalReceipts{}

func (x routedProposalReceipts) HasSession(ctx context.Context, sid string) (bool, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (bool, error) {
		return s.ProposalReceipts.HasSession(ctx, sid)
	})
}

func (x routedProposalReceipts) GetProposalReceipt(ctx context.Context, sid, id string) (effect.ProposalReceipt, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (effect.ProposalReceipt, error) {
		return s.ProposalReceipts.GetProposalReceipt(ctx, sid, id)
	})
}

func (x routedProposalReceipts) PutProposalReceipt(ctx context.Context, receipt effect.ProposalReceipt) (effect.ProposalReceipt, error) {
	return routeValue(ctx, x.r, shard.SessionData, receipt.SessionID, func(ctx context.Context, s *Stores) (effect.ProposalReceipt, error) {
		return s.ProposalReceipts.PutProposalReceipt(ctx, receipt)
	})
}

func (x routedProposalReceipts) DeleteSession(ctx context.Context, sid string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.ProposalReceipts.DeleteSession(ctx, sid)
	})
}

type routedInputAcceptances struct{ r *storeRouter }

var _ inputindex.Store = routedInputAcceptances{}

func (x routedInputAcceptances) State(ctx context.Context, sid string) (inputindex.IndexState, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (inputindex.IndexState, error) {
		return s.InputAcceptances.State(ctx, sid)
	})
}

func (x routedInputAcceptances) Lookup(ctx context.Context, sid, id string, through uint64) ([]inputindex.Acceptance, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) ([]inputindex.Acceptance, error) {
		return s.InputAcceptances.Lookup(ctx, sid, id, through)
	})
}

func (x routedInputAcceptances) IndexAppend(ctx context.Context, sid string, after uint64, events []*v2.Event) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.InputAcceptances.IndexAppend(ctx, sid, after, events)
	})
}

func (x routedInputAcceptances) BackfillPage(ctx context.Context, sid string, after uint64, events []*v2.Event) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.InputAcceptances.BackfillPage(ctx, sid, after, events)
	})
}

func (x routedInputAcceptances) DeleteSession(ctx context.Context, sid string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.InputAcceptances.DeleteSession(ctx, sid)
	})
}

func (x routedInputAcceptances) HasSession(ctx context.Context, sid string) (bool, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (bool, error) {
		return s.InputAcceptances.HasSession(ctx, sid)
	})
}

type routedInteractions struct{ r *storeRouter }

var _ interaction.Store = routedInteractions{}

func (x routedInteractions) Watermark(ctx context.Context, sid string) (uint64, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (uint64, error) {
		return s.Interactions.Watermark(ctx, sid)
	})
}

func (x routedInteractions) Lookup(ctx context.Context, sid, id string, through uint64) (interaction.Row, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (interaction.Row, error) {
		return s.Interactions.Lookup(ctx, sid, id, through)
	})
}

func (x routedInteractions) IndexAppend(ctx context.Context, sid string, after uint64, events []*v2.Event) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.Interactions.IndexAppend(ctx, sid, after, events)
	})
}

func (x routedInteractions) BackfillPage(ctx context.Context, sid string, after uint64, events []*v2.Event) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.Interactions.BackfillPage(ctx, sid, after, events)
	})
}

func (x routedInteractions) DeleteSession(ctx context.Context, sid string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.Interactions.DeleteSession(ctx, sid)
	})
}

func (x routedInteractions) HasSession(ctx context.Context, sid string) (bool, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (bool, error) {
		return s.Interactions.HasSession(ctx, sid)
	})
}

type routedSummaries struct{ r *storeRouter }

var _ summary.Store = routedSummaries{}

func (x routedSummaries) Record(ctx context.Context, c summary.Checkpoint) error {
	return routeErr(ctx, x.r, shard.SessionData, c.SessionID, func(ctx context.Context, s *Stores) error {
		return s.Summaries.Record(ctx, c)
	})
}

func (x routedSummaries) ListValid(ctx context.Context, sid string, through uint64) ([]summary.Checkpoint, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) ([]summary.Checkpoint, error) {
		return s.Summaries.ListValid(ctx, sid, through)
	})
}

func (x routedSummaries) InvalidateBySource(ctx context.Context, sid, kind, id string, epoch uint64, reason string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.Summaries.InvalidateBySource(ctx, sid, kind, id, epoch, reason)
	})
}

func (x routedSummaries) InvalidateBySummary(ctx context.Context, sid, id, reason string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.Summaries.InvalidateBySummary(ctx, sid, id, reason)
	})
}

func (x routedSummaries) SweepInvalidated(ctx context.Context, sid string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.Summaries.SweepInvalidated(ctx, sid)
	})
}

func (x routedSummaries) DeleteSession(ctx context.Context, sid string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.Summaries.DeleteSession(ctx, sid)
	})
}

func (x routedSummaries) HasSession(ctx context.Context, sid string) (bool, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (bool, error) {
		return s.Summaries.HasSession(ctx, sid)
	})
}

func (x routedSummaries) CoversDeletions(deletions lifecycle.Deletions) bool {
	d, ok := deletions.(routedDeletions)
	return ok && d.r == x.r
}

func (x routedSummaries) CoversLog(log eventlog.Log) bool {
	l, ok := log.(routedLog)
	return ok && l.r == x.r
}

func (x routedSummaries) ListValidLive(ctx context.Context, scope lifecycle.Scope, through uint64) ([]summary.Checkpoint, bool, error) {
	return withVisibleOwner(ctx, x.r, scope, func(ctx context.Context, s *Stores, local lifecycle.Scope) ([]summary.Checkpoint, bool, error) {
		return summary.ListLive(ctx, s.Summaries, s.Deletions, s.Log, local, through)
	})
}
