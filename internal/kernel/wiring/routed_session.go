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

func (x routedLog) Append(ctx context.Context, sessionID string, expectedSeq uint64, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	return routeValue(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) (uint64, error) {
		return s.Log.Append(ctx, sessionID, expectedSeq, envelopes, events...)
	})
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

func (x routedLog) LoadProjection(ctx context.Context, sessionID string, includeSnapshot, skipIfDeleted bool) (*v2.SessionSnapshot, []*v2.Event, bool, error) {
	type res struct {
		snap    *v2.SessionSnapshot
		events  []*v2.Event
		deleted bool
	}
	r, err := routeValue(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) (res, error) {
		if pl, ok := s.Log.(eventlog.ProjectionLoader); ok {
			snap, events, deleted, err := pl.LoadProjection(ctx, sessionID, includeSnapshot, skipIfDeleted)
			return res{snap: snap, events: events, deleted: deleted}, err
		}
		var snap *v2.SessionSnapshot
		var err error
		if includeSnapshot && s.Snapshots != nil {
			snap, err = s.Snapshots.Get(ctx, sessionID)
			if err != nil && !errors.Is(err, session.ErrSnapshotCorrupt) {
				return res{}, err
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
			return res{}, err
		}
		if snap != nil && (len(events) == 0 || events[0].GetSeq() != snap.GetSeq() || events[0].GetSessionId() != sessionID) {
			snap = nil
			events, err = eventlog.ReadAll(ctx, s.Log, sessionID, 0)
			if err != nil {
				return res{}, err
			}
		} else if snap != nil {
			events = events[1:]
		}
		return res{snap: snap, events: events}, nil
	})
	return r.snap, r.events, r.deleted, err
}

func (x routedLog) SyncProjection(ctx context.Context, sessionID string, afterSeq uint64) ([]*v2.Event, bool, bool, error) {
	type res struct {
		events   []*v2.Event
		anchorOK bool
		deleted  bool
	}
	r, err := routeValue(ctx, x.r, shard.SessionData, sessionID, func(ctx context.Context, s *Stores) (res, error) {
		if pl, ok := s.Log.(eventlog.ProjectionLoader); ok {
			events, anchorOK, deleted, err := pl.SyncProjection(ctx, sessionID, afterSeq)
			return res{events: events, anchorOK: anchorOK, deleted: deleted}, err
		}
		return res{}, nil
	})
	return r.events, r.anchorOK, r.deleted, err
}

type routedSnapshots struct{ r *storeRouter }

var _ session.Snapshots = routedSnapshots{}

func (x routedSnapshots) IntegratedWithLog() bool {
	if len(x.r.stores) == 0 {
		return false
	}
	for _, s := range x.r.stores {
		intg, ok := s.Snapshots.(interface{ IntegratedWithLog() bool })
		if !ok || !intg.IntegratedWithLog() {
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

func (x routedEffects) CreateMany(ctx context.Context, rows []effect.Effect) ([]effect.Effect, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	sid := rows[0].SessionID
	same := true
	for _, row := range rows[1:] {
		if row.SessionID != sid {
			same = false
			break
		}
	}
	if !same {
		out := make([]effect.Effect, 0, len(rows))
		for _, row := range rows {
			created, err := x.Create(ctx, row)
			if err != nil {
				return nil, err
			}
			out = append(out, created)
		}
		return out, nil
	}
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) ([]effect.Effect, error) {
		if batcher, ok := s.Effects.(interface {
			CreateMany(context.Context, []effect.Effect) ([]effect.Effect, error)
		}); ok {
			return batcher.CreateMany(ctx, rows)
		}
		out := make([]effect.Effect, 0, len(rows))
		for _, row := range rows {
			created, err := s.Effects.Create(ctx, row)
			if err != nil {
				return nil, err
			}
			out = append(out, created)
		}
		return out, nil
	})
}

func (x routedEffects) CreateWithProposalReceipt(ctx context.Context, proposals effect.ProposalReceipts, rows []effect.Effect, r effect.ProposalReceipt) ([]effect.Effect, effect.ProposalReceipt, error) {
	if len(rows) == 0 {
		stored, err := proposals.PutProposalReceipt(ctx, r)
		return nil, stored, err
	}
	rp, ok := proposals.(routedProposalReceipts)
	if !ok || rp.r != x.r {
		stored, err := proposals.PutProposalReceipt(ctx, r)
		if err != nil {
			return nil, effect.ProposalReceipt{}, err
		}
		created, err := x.CreateMany(ctx, rows)
		return created, stored, err
	}
	same := true
	for _, row := range rows {
		if row.SessionID != r.SessionID {
			same = false
			break
		}
	}
	if !same {
		stored, err := proposals.PutProposalReceipt(ctx, r)
		if err != nil {
			return nil, effect.ProposalReceipt{}, err
		}
		created, err := x.CreateMany(ctx, rows)
		return created, stored, err
	}
	type res struct {
		created []effect.Effect
		stored  effect.ProposalReceipt
	}
	out, err := routeValue(ctx, x.r, shard.SessionData, r.SessionID, func(ctx context.Context, s *Stores) (res, error) {
		if batcher, ok := s.Effects.(interface {
			CreateWithProposalReceipt(context.Context, effect.ProposalReceipts, []effect.Effect, effect.ProposalReceipt) ([]effect.Effect, effect.ProposalReceipt, error)
		}); ok {
			created, stored, err := batcher.CreateWithProposalReceipt(ctx, s.ProposalReceipts, rows, r)
			return res{created: created, stored: stored}, err
		}
		stored, err := s.ProposalReceipts.PutProposalReceipt(ctx, r)
		if err != nil {
			return res{}, err
		}
		created := make([]effect.Effect, 0, len(rows))
		for _, row := range rows {
			c, err := s.Effects.Create(ctx, row)
			if err != nil {
				return res{}, err
			}
			created = append(created, c)
		}
		return res{created: created, stored: stored}, nil
	})
	return out.created, out.stored, err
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

func (x routedSummaries) ListValidLive(ctx context.Context, sid string, through uint64) ([]summary.Checkpoint, bool, error) {
	type res struct {
		rows    []summary.Checkpoint
		deleted bool
	}
	r, err := routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (res, error) {
		if lr, ok := s.Summaries.(interface {
			ListValidLive(context.Context, string, uint64) ([]summary.Checkpoint, bool, error)
		}); ok {
			rows, deleted, err := lr.ListValidLive(ctx, sid, through)
			return res{rows: rows, deleted: deleted}, err
		}
		rows, err := s.Summaries.ListValid(ctx, sid, through)
		if err != nil {
			return res{}, err
		}
		if s.Deletions == nil {
			return res{rows: rows}, nil
		}
		gone, err := lifecycle.Deleted(ctx, s.Deletions, sid)
		return res{rows: rows, deleted: gone}, err
	})
	return r.rows, r.deleted, err
}
