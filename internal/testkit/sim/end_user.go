package sim

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/grant"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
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

type barrierPush struct {
	notify.Registry
	w *World
}

func (r barrierPush) Register(ctx context.Context, d *notify.Device, at time.Time) error {
	return r.w.endUserWrite(func() error { return r.Registry.Register(ctx, d, at) })
}

type barrierGrants struct {
	grant.Store
	w *World
}

func (s barrierGrants) Create(ctx context.Context, g *grant.Grant) error {
	if slot, err := ids.SlotOf(g.ID); err != nil || slot != shard.Hash(g.EndUser) {
		s.w.violations = append(s.w.violations, "grant ID lost real EndUser slot")
	}
	s.w.Stats.EndUserGrantIDs++
	return s.w.endUserWrite(func() error { return s.Store.Create(ctx, g) })
}

type barrierTiers struct {
	usage.TierStore
	w *World
}

func (s barrierTiers) Put(ctx context.Context, bl, eu, tier string, at time.Time) error {
	err := s.w.endUserWrite(func() error { return s.TierStore.Put(ctx, bl, eu, tier, at) })
	if err == nil && s.w.skipTierRecheck {
		panic(tierWriterCrash{})
	}
	return err
}

type barrierConsents struct {
	consent.Store
	w *World
}

func (s barrierConsents) Put(ctx context.Context, bl, eu string, kind consent.Kind, at time.Time) error {
	return s.w.endUserWrite(func() error { return s.Store.Put(ctx, bl, eu, kind, at) })
}

type barrierRevocations struct {
	revocation.Store
	w *World
}

func (s barrierRevocations) Revoke(ctx context.Context, r revocation.Record) (row revocation.Record, err error) {
	late := s.w.endUserWriteHook != nil && s.w.endUserWriteBefore
	err = s.w.endUserWrite(func() error {
		var writeErr error
		row, writeErr = s.Store.Revoke(ctx, r)
		return writeErr
	})
	if late && err == nil {
		s.w.lateLedgerWrite = true
	}
	return
}

type barrierBudgets struct {
	usage.BudgetStore
	w *World
}

func (s barrierBudgets) InitBudget(ctx context.Context, bl, eu, root, sid string, limits map[string]int64, at time.Time) error {
	late := s.w.endUserWriteHook != nil && s.w.endUserWriteBefore
	err := s.w.endUserWrite(func() error { return s.BudgetStore.InitBudget(ctx, bl, eu, root, sid, limits, at) })
	if late && err == nil {
		s.w.lateLedgerWrite = true
	}
	return err
}

type tierWriterCrash struct{}

func (w *World) crashTierWriter(ctx context.Context, user string) (err error) {
	w.skipTierRecheck = true
	defer func() {
		w.skipTierRecheck = false
		if v := recover(); v != nil {
			if _, ok := v.(tierWriterCrash); !ok {
				panic(v)
			}
			if w.crashedTierUsers == nil {
				w.crashedTierUsers = map[string]bool{}
			}
			w.crashedTierUsers[user] = true
			w.Stats.TierWriterCrashes++
			err = nil
		}
	}()
	_, err = w.svc.PutTier(ctx, simBusinessLine, user, "pro")
	return fmt.Errorf("invariant: tier writer did not crash: %w", err)
}

func (w *World) deleteWithLedgerWrite(user string, budget bool) error {
	ctx := context.Background()
	w.endUserWriteBefore = w.tierRNG.IntN(2) == 0
	w.lateLedgerWrite = false
	w.endUserWriteHook = func() error {
		_, err := w.svc.DeleteEndUser(ctx, simBusinessLine, user)
		return err
	}
	defer func() { w.endUserWriteHook = nil }()
	now := w.clock.Now()
	if budget {
		sid, err := ids.SessionID("budget-barrier", user)
		if err != nil {
			return err
		}
		root, err := ids.WithSession("exec", "budget-barrier", sid)
		if err != nil {
			return err
		}
		err = w.svc.Budgets.InitBudget(ctx, simBusinessLine, user, root, sid, map[string]int64{"calls": 1}, now)
		if !errors.Is(err, usage.ErrBudgetDeleted) {
			return fmt.Errorf("invariant: budget write during deletion returned %w", err)
		}
	} else {
		_, err := w.svc.Revocations.Revoke(ctx, revocation.Record{
			Key:           revocation.Key{BusinessLine: simBusinessLine, EndUser: user, Kind: "consent", ID: string(consent.Kind("health"))},
			MinValidEpoch: uint64(now.UnixMicro()), RevokedAt: now, UpdatedAt: now, Reason: "sim",
		})
		if !errors.Is(err, revocation.ErrDeleted) {
			return fmt.Errorf("invariant: revocation write during deletion returned %w", err)
		}
	}
	if w.endUserWriteHook != nil {
		return errors.New("invariant: account deletion did not interleave with the ledger write")
	}
	if w.endUserWriteBefore {
		if !w.lateLedgerWrite {
			return errors.New("invariant: late ledger write did not reach storage after deletion")
		}
		if budget {
			if exists, err := w.stores.Budgets.HasEndUser(ctx, simBusinessLine, user); err != nil || exists {
				return fmt.Errorf("invariant: late budget survived recheck: %v, %w", exists, err)
			}
			w.Stats.LateBudgetsWithdrawn++
		} else {
			if exists, err := w.stores.Revocations.HasEndUser(ctx, simBusinessLine, user); err != nil || exists {
				return fmt.Errorf("invariant: late revocation survived recheck: %v, %w", exists, err)
			}
			w.Stats.LateRevocationsWithdrawn++
		}
	}
	w.Stats.EndUserBarrierWithdrawn++
	return nil
}

func (w *World) deleteWithEndUserWrite(user string) error {
	if w.opts.Tiers {
		actions := 5
		if w.faults {
			actions++
		}
		switch w.tierRNG.IntN(actions) {
		case 1:
			return w.deleteWithTierWrite(user, false)
		case 2:
			return w.deleteWithConsentWrite(user)
		case 3:
			return w.deleteWithLedgerWrite(user, false)
		case 4:
			return w.deleteWithLedgerWrite(user, true)
		case 5:
			return w.deleteWithTierWrite(user, true)
		}
	}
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
	switch w.rng.IntN(5) {
	case 0:
		_, err = w.svc.Create(ctx, service.CreateRequest{BusinessLine: simBusinessLine, EndUser: user, TargetID: simTargetID})
		want = service.ErrNotFound
	case 1:
		w.meter.Speech(ctx, usage.Scope{BusinessLine: simBusinessLine, EndUser: user}, id, "sim@1", "echo/any", 1, 0, w.clock.Now())
		rows, e := w.usage.Report(ctx, usage.Query{BusinessLine: simBusinessLine, EndUser: user, To: w.clock.Now().Add(time.Hour), GroupBy: usage.ByEndUser})
		if e != nil || len(rows) != 0 {
			return fmt.Errorf("invariant: late usage was not anonymized: %w", e)
		}
	case 2, 3:
		_, err = w.hub.Connect(ctx, &v2.Hello{NodeId: id, BusinessLine: simBusinessLine, EndUser: user, Label: "late", ClientOnly: w.chance(0.5), PushPlatform: "sim", PushToken: "late-token"})
		want = node.ErrNotFound
	case 4:
		_, err = w.core.Grants.Create(ctx, user, simBusinessLine, "other", []grant.Scope{"prefs"}, time.Time{})
		want = grant.ErrNotFound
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

func (w *World) deleteWithTierWrite(user string, crash bool) error {
	ctx := context.Background()
	remove := func() error {
		_, err := w.svc.DeleteEndUser(ctx, simBusinessLine, user)
		return err
	}
	if crash {
		w.endUserWriteHook, w.endUserWriteBefore = remove, true
	} else {
		switch w.tierRNG.IntN(3) {
		case 0:
			w.endUserWriteHook, w.endUserWriteBefore = remove, true
		case 1:
			w.endUserWriteHook, w.endUserWriteBefore = remove, false
		default:
			if err := remove(); err != nil {
				return err
			}
		}
	}
	defer func() { w.endUserWriteHook = nil }()
	if crash {
		if err := w.crashTierWriter(ctx, user); err != nil {
			return err
		}
		if tier, err := w.stores.Tiers.Get(ctx, simBusinessLine, user); err != nil || tier != "pro" {
			return fmt.Errorf("invariant: skipped recheck left no late tier: %q, %w", tier, err)
		}
	} else {
		interleaved := w.endUserWriteHook != nil
		if _, err := w.svc.PutTier(ctx, simBusinessLine, user, "pro"); !errors.Is(err, service.ErrNotFound) {
			return fmt.Errorf("invariant: tier write during deletion returned %w", err)
		}
		if interleaved {
			w.Stats.TiersWithdrawn++
		}
		w.Stats.EndUserBarrierWithdrawn++
	}
	if w.endUserWriteHook != nil {
		return errors.New("invariant: account deletion did not interleave with tier write")
	}
	return nil
}

func (w *World) deleteWithConsentWrite(user string) error {
	ctx := context.Background()
	remove := func() error {
		_, err := w.svc.DeleteEndUser(ctx, simBusinessLine, user)
		return err
	}
	switch w.tierRNG.IntN(3) {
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
	interleaved := w.endUserWriteHook != nil
	if _, err := w.svc.PutConsent(ctx, simBusinessLine, user, consent.Kind("health")); !errors.Is(err, service.ErrNotFound) {
		return fmt.Errorf("invariant: consent write during deletion returned %w", err)
	}
	if w.endUserWriteHook != nil {
		return errors.New("invariant: account deletion did not interleave with consent write")
	}
	if interleaved {
		w.Stats.ConsentsWithdrawn++
	}
	w.Stats.EndUserBarrierWithdrawn++
	return nil
}

func (w *World) consented(user string) (bool, error) {
	at, err := w.stores.Consents.Get(context.Background(), simBusinessLine, user, consent.Kind("health"))
	return !at.IsZero(), err
}

func (w *World) checkEndUserDeleted(final bool) error {
	ctx := context.Background()
	for _, user := range w.deletedUsers {
		for _, part := range w.stores.Shards() {
			if exists, err := part.Revocations.HasEndUser(ctx, simBusinessLine, user); exists || err != nil {
				return fmt.Errorf("invariant: deleted account retains revocations: %v, %w", exists, err)
			}
			if exists, err := part.Budgets.HasEndUser(ctx, simBusinessLine, user); exists || err != nil {
				return fmt.Errorf("invariant: deleted account retains budgets: %v, %w", exists, err)
			}
		}
		b, err := w.deletions.GetEndUser(ctx, simBusinessLine, user)
		if errors.Is(err, lifecycle.ErrNotFound) {
			if tier, err := w.stores.Tiers.Get(ctx, simBusinessLine, user); err != nil || tier != "" {
				return errors.New("invariant: tier survived removal of account deletion barrier")
			}
			if ok, err := w.consented(user); err != nil || ok {
				return errors.New("invariant: consent survived removal of account deletion barrier")
			}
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
		if !w.crashedTierUsers[user] {
			if tier, err := w.stores.Tiers.Get(ctx, simBusinessLine, user); err != nil || tier != "" {
				return errors.New("invariant: deleted account still has a tier")
			}
		}
		if ok, err := w.consented(user); err != nil || ok {
			return errors.New("invariant: deleted account still has a consent")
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
	for _, part := range w.stores.Shards() {
		if nodes, err := part.Dir.List(ctx, node.Scope{BusinessLine: simBusinessLine, EndUser: user}); err != nil || len(nodes) != 0 {
			return fmt.Errorf("invariant: deleted account still has nodes: %w", err)
		}
		inbox := part.Inbox.(interface {
			HasEndUser(context.Context, string) (bool, error)
		})
		if has, err := inbox.HasEndUser(ctx, user); err != nil || has {
			return fmt.Errorf("invariant: deleted account still has inbox calls or versions: %v, %w", has, err)
		}
		if devices, err := part.Push.List(ctx, simBusinessLine, user); err != nil || len(devices) != 0 {
			return fmt.Errorf("invariant: deleted account still has push devices: %w", err)
		}
		if grants, err := part.Grants.List(ctx, user, simBusinessLine); err != nil || len(grants) != 0 {
			return fmt.Errorf("invariant: deleted account still has grants: %w", err)
		}
		from, to := time.Unix(0, 0), w.clock.Now().Add(time.Hour)
		if rows, err := part.Usage.Report(ctx, usage.Query{BusinessLine: simBusinessLine, EndUser: user, From: from, To: to, GroupBy: usage.ByEndUser}); err != nil || len(rows) != 0 {
			return fmt.Errorf("invariant: deleted account still has named usage entries: %w", err)
		}
		if cost, err := part.Usage.Spent(ctx, simBusinessLine, user, from, to); err != nil || cost != 0 {
			return fmt.Errorf("invariant: deleted account still has named usage totals: %v, %w", cost, err)
		}
	}
	return nil
}

func (w *World) fingerprintEndUsers(h io.Writer) {
	ctx := context.Background()
	for _, user := range append(slices.Clone(w.users), w.deletedUsers...) {
		grants, err := w.stores.Grants.List(ctx, user, simBusinessLine)
		for _, g := range grants {
			fmt.Fprintf(h, "grant:%s|%s|%s|%s|%v;", g.ID, g.EndUser, g.From, g.To, g.RevokedAt)
		}
		fmt.Fprintf(h, "grant-error:%v;", err)
	}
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
		if w.crashedTierUsers[user] {
			w.Stats.TierCrashRecoveries++
		}
	}
	return w.checkEndUserDeleted(true)
}
