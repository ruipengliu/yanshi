package sim

import (
	"context"
	"errors"
	"fmt"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

func (w *World) endUserWrite(write func() error) error {
	hook := w.endUserWriteHook
	if hook == nil {
		return write()
	}
	w.endUserWriteHook = nil
	if w.endUserWriteBefore {
		if err := hook(); err != nil {
			return err
		}
		return write()
	}
	if err := write(); err != nil {
		return err
	}
	return hook()
}

type barrierIndex struct {
	lifecycle.Index
	w *World
}

func (x barrierIndex) Put(ctx context.Context, s *lifecycle.Session) (inserted bool, err error) {
	err = x.w.endUserWrite(func() error {
		var e error
		inserted, e = x.Index.Put(ctx, s)
		return e
	})
	return
}

type barrierDirectory struct {
	node.Directory
	w *World
}

func (d barrierDirectory) Register(ctx context.Context, info node.Info) (label string, gen uint64, err error) {
	err = d.w.endUserWrite(func() error {
		var e error
		label, gen, e = d.Directory.Register(ctx, info)
		return e
	})
	return
}

func (w *World) deleteAccount() error {
	i := w.rng.IntN(len(w.users))
	user := w.users[i]
	w.CollectStats()
	if err := w.deleteWithEndUserWrite(user); err != nil {
		return err
	}
	w.Stats.AccountDeletions++
	w.deletedUsers = append(w.deletedUsers, user)
	w.generation++
	w.users[i] = fmt.Sprintf("u%d-g%d", i, w.generation)
	w.tracef("delete account %s", user)
	return w.replace(i)
}

func (w *World) deleteWithEndUserWrite(user string) error {
	ctx := context.Background()
	remove := func() error {
		_, err := w.svc.DeleteEndUser(ctx, simBusinessLine, user)
		return err
	}
	switch w.rng.IntN(3) {
	case 0:
		w.endUserWriteHook, w.endUserWriteBefore = remove, true
	case 1:
		w.endUserWriteHook, w.endUserWriteBefore = remove, false
	default:
		if err := remove(); err != nil {
			return err
		}
	}
	defer func() { w.endUserWriteHook = nil }()
	w.nextInput++
	id := fmt.Sprintf("barrier-%d", w.nextInput)
	var err error
	var want error
	switch w.rng.IntN(2) {
	case 0:
		_, err = w.svc.Create(ctx, service.CreateRequest{BusinessLine: simBusinessLine, EndUser: user, TargetID: simTargetID})
		want = service.ErrNotFound
	case 1:
		_, err = w.hub.Connect(ctx, &v1.Hello{NodeId: id, BusinessLine: simBusinessLine, EndUser: user, Label: "late"})
		want = node.ErrNotFound
	}
	if want != nil && !errors.Is(err, want) {
		return fmt.Errorf("invariant: write during account deletion returned %w, want %s", err, want.Error())
	}
	if w.endUserWriteHook != nil {
		return errors.New("invariant: account deletion did not interleave with the write")
	}
	w.Stats.EndUserBarrierWithdrawn++
	return nil
}

func (w *World) checkEndUserDeleted(final bool) error {
	ctx := context.Background()
	for _, user := range w.deletedUsers {
		b, err := w.deletions.GetEndUser(ctx, simBusinessLine, user)
		if errors.Is(err, lifecycle.ErrNotFound) {
			if err := w.checkEndUserHolders(ctx, user); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		if final && b.CompletedAt.IsZero() {
			return errors.New("invariant: account deletion never completed")
		}
		if b.CompletedAt.IsZero() {
			continue
		}
		if ids, err := w.index.IDsOf(ctx, simBusinessLine, user); err != nil || len(ids) != 0 {
			return errors.New("invariant: deleted account still has indexed sessions")
		}
		if err := w.checkEndUserHolders(ctx, user); err != nil {
			return err
		}
	}
	return nil
}

func (w *World) checkEndUserHolders(ctx context.Context, user string) error {
	if nodes, err := w.stores.Nodes.List(ctx, node.Scope{BusinessLine: simBusinessLine, EndUser: user}); err != nil || len(nodes) != 0 {
		return fmt.Errorf("invariant: deleted account still has nodes: %w", err)
	}
	inbox := w.stores.Inbox.(interface {
		HasEndUser(context.Context, string) (bool, error)
	})
	if has, err := inbox.HasEndUser(ctx, user); err != nil || has {
		return fmt.Errorf("invariant: deleted account still has inbox calls or versions: %v, %w", has, err)
	}
	return nil
}

func (w *World) expireEndUserBarriers() error {
	ctx := context.Background()
	until := w.clock.Now()
	for _, user := range w.deletedUsers {
		b, err := w.deletions.GetEndUser(ctx, simBusinessLine, user)
		if errors.Is(err, lifecycle.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if b.CompletedAt.IsZero() {
			return errors.New("invariant: account deletion never completed before grace expiry")
		}
		if b.ExpiresAt.After(until) {
			until = b.ExpiresAt
		}
	}
	w.clock.Advance(until.Sub(w.clock.Now()))
	for round := 0; round <= len(w.deletedUsers)/100; round++ {
		if err := w.janitors[0].Sweep(ctx); err != nil {
			return err
		}
	}
	for _, user := range w.deletedUsers {
		if _, err := w.deletions.GetEndUser(ctx, simBusinessLine, user); !errors.Is(err, lifecycle.ErrNotFound) {
			return fmt.Errorf("invariant: expired account deletion barrier remains: %w", err)
		}
	}
	return w.checkEndUserDeleted(true)
}
