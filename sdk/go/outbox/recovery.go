package outbox

import (
	"context"
	"errors"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

func (c *Consumer) scan(ctx context.Context, key PartitionKey, p Checkpoint) (TransitionKind, string, error) {
	next := p
	switch {
	case len(p.Pending) > 0:
		sid := p.Pending[0]
		kind, err := c.recoverSession(ctx, key, p, sid, func(next *Checkpoint) {
			next.Pending = next.Pending[1:]
			if len(next.Pending) == 0 {
				finishAccountPage(next)
			}
		})
		return kind, sid, err
	case p.Owner == "":
		owner, err := c.accounts.NextAccount(ctx, p.OwnerCursor)
		if err != nil {
			return "", "", err
		}
		if err := nextID(owner, p.OwnerCursor); err != nil {
			return "", "", err
		}
		if owner == "" {
			next.Phase = Confirm
		}
		next.Owner = owner
	default:
		page, err := c.source.Account(ctx, key.Handle, p.Head, p.Owner, p.SessionCursor, c.opts.PageSize)
		if err != nil {
			return "", "", err
		}
		last := p.SessionCursor
		for _, sid := range page.GetSessionIds() {
			if sid == "" || nextID(sid, last) != nil {
				return "", "", errors.New("outbox: unordered session list")
			}
			last = sid
		}
		if nextID(page.GetNextSession(), p.SessionCursor) != nil ||
			(page.GetNextSession() != "" && page.GetNextSession() < last) {
			return "", "", errors.New("outbox: invalid session cursor")
		}
		next.Pending, next.NextSession = page.GetSessionIds(), page.GetNextSession()
		if len(next.Pending) == 0 {
			finishAccountPage(&next)
		}
	}
	return "", "", c.save(ctx, key, p, next, nil)
}

func finishAccountPage(next *Checkpoint) {
	next.SessionCursor = next.NextSession
	next.NextSession = ""
	if next.SessionCursor == "" {
		next.OwnerCursor, next.Owner = next.Owner, ""
	}
}

func (c *Consumer) confirm(ctx context.Context, key PartitionKey, p Checkpoint) (TransitionKind, string, error) {
	sid, err := c.store.KnownSession(ctx, p.KnownCursor)
	if err != nil {
		return "", "", err
	}
	if err := nextID(sid, p.KnownCursor); err != nil {
		return "", "", err
	}
	if sid == "" {
		next := Checkpoint{Round: p.Round, Phase: Follow, Head: p.Head, Cursor: p.Head}
		return Recovered, "", c.save(ctx, key, p, next, nil)
	}
	kind, err := c.recoverSession(ctx, key, p, sid, func(next *Checkpoint) { next.KnownCursor = sid })
	return kind, sid, err
}

func (c *Consumer) recoverSession(ctx context.Context, key PartitionKey, p Checkpoint, sid string, finish func(*Checkpoint)) (TransitionKind, error) {
	known, err := c.store.Session(ctx, sid)
	if err != nil {
		return "", err
	}
	next := p
	complete := func() {
		next.SnapshotSeq = 0
		finish(&next)
	}
	// Shared session progress may already have advanced past this round's snapshot via another catch-up pass.
	if known.Gone || (p.SnapshotSeq != 0 && known.ThroughSeq >= p.SnapshotSeq) ||
		(p.Phase == Confirm && key.Single && known.SingleSeenHandle == key.Handle && known.SingleSeenRound == p.Round) {
		complete()
		return "", c.save(ctx, key, p, next, nil)
	}
	page, err := c.source.Facts(ctx, key.Handle, p.Head, sid, known.ThroughSeq, p.SnapshotSeq, c.opts.PageSize)
	if errors.Is(err, ErrDeleted) {
		complete()
		return ConfirmedDeletion, c.save(ctx, key, p, next, func(tx Tx) error {
			state, err := tx.Session(sid)
			if err != nil || state.Gone {
				return err
			}
			if err := tx.ConfirmDeletion(sid); err != nil {
				return err
			}
			state.Gone = true
			return tx.SaveSession(sid, state)
		})
	}
	if err != nil {
		return "", err
	}
	if page.GetOutOfPartition() {
		complete()
		return "", c.save(ctx, key, p, next, nil)
	}
	through, snapshot := page.GetThroughSeq(), page.GetSnapshotSeq()
	more := page.GetMore()
	if snapshot == 0 || through < known.ThroughSeq || through > snapshot ||
		(p.SnapshotSeq != 0 && p.SnapshotSeq != snapshot) || more != (through < snapshot) ||
		(more && through == known.ThroughSeq) {
		return "", errors.New("outbox: invalid fact scan progress")
	}
	seq := known.ThroughSeq
	for _, fact := range page.GetV2Facts() {
		if fact.GetSessionId() != sid || fact.GetSeq() <= seq || fact.GetSeq() > through {
			return "", errors.New("outbox: unordered fact page")
		}
		seq = fact.GetSeq()
	}
	if more {
		next.SnapshotSeq = snapshot
	} else {
		complete()
	}
	return "", c.save(ctx, key, p, next, func(tx Tx) error {
		state, err := tx.Session(sid)
		if err != nil || state.Gone {
			return err
		}
		var fresh []*v2.Event
		for _, fact := range page.GetV2Facts() {
			if fact.GetSeq() > state.ThroughSeq {
				fresh = append(fresh, fact)
			}
		}
		if len(fresh) > 0 {
			if err := tx.ApplyFacts(sid, fresh); err != nil {
				return err
			}
		}
		state.ThroughSeq = max(state.ThroughSeq, through)
		if !more && key.Single {
			state.SingleSeenRound, state.SingleSeenHandle = p.Round, key.Handle
		}
		return tx.SaveSession(sid, state)
	})
}
