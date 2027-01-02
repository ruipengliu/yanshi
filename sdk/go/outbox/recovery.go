package outbox

import (
	"context"
	"errors"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"google.golang.org/protobuf/proto"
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
		if err := validateAccount(page, p.SessionCursor, c.opts.PageSize); err != nil {
			return "", "", err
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
	// Recovery on another partition may have already advanced the shared session watermark.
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
	if err := validateFacts(page, sid, known.ThroughSeq, p.SnapshotSeq, c.opts.PageSize); err != nil {
		return "", err
	}
	if page.GetOutOfPartition() {
		complete()
		return "", c.save(ctx, key, p, next, nil)
	}
	through, snapshot, more := page.GetThroughSeq(), page.GetSnapshotSeq(), page.GetMore()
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
		var fresh []*v1.Event
		for _, fact := range page.GetFacts() {
			if fact.GetSeq() > state.ThroughSeq {
				fresh = append(fresh, proto.CloneOf(fact))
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
