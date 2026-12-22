package sim

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/memory"
	"yanshi/internal/consent"
	"yanshi/internal/ids"
	"yanshi/internal/lifecycle"
	"yanshi/internal/node"
	"yanshi/internal/notify"
	"yanshi/internal/revocation"
	"yanshi/internal/service"
	"yanshi/internal/shard"
	"yanshi/internal/usage"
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

type barrierMemory struct {
	memory.Store
	w *World
}

func (s barrierMemory) Insert(ctx context.Context, m *memory.Memory, v *memory.Vector) error {
	return s.put(m, func() error { return s.Store.Insert(ctx, m, v) })
}

func (s barrierMemory) PutReplacing(ctx context.Context, m *memory.Memory, v *memory.Vector, old *memory.Memory, at time.Time) error {
	return s.put(m, func() error { return s.Store.PutReplacing(ctx, m, v, old, at) })
}

func (s barrierMemory) put(m *memory.Memory, write func() error) error {
	if slot, err := ids.SlotOf(m.ID); err != nil || slot != shard.Hash(m.EndUser) {
		s.w.violations = append(s.w.violations, "memory ID lost real EndUser slot")
	}
	s.w.Stats.EndUserMemoryIDs++
	return s.w.endUserWrite(write)
}

type barrierGrants struct {
	memory.Grants
	w *World
}

func (s barrierGrants) Create(ctx context.Context, g *memory.Grant) error {
	if slot, err := ids.SlotOf(g.ID); err != nil || slot != shard.Hash(g.EndUser) {
		s.w.violations = append(s.w.violations, "grant ID lost real EndUser slot")
	}
	s.w.Stats.EndUserGrantIDs++
	return s.w.endUserWrite(func() error { return s.Grants.Create(ctx, g) })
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

func (w *World) deleteWithLedgerWrite(user string, budget bool) error {
	ctx := context.Background()
	w.endUserWriteBefore = w.tierRNG.IntN(2) == 0
	w.lateLedgerWrite = false
	w.endUserWriteHook = func() error {
		_, err := w.svc.DeleteEndUser(ctx, "bl", user)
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
		err = w.svc.Budgets.InitBudget(ctx, "bl", user, root, sid, map[string]int64{"calls": 1}, now)
		if !errors.Is(err, usage.ErrBudgetDeleted) {
			return fmt.Errorf("invariant: budget write during deletion returned %v", err)
		}
	} else {
		_, err := w.svc.Revocations.Revoke(ctx, revocation.Record{
			Key:           revocation.Key{BusinessLine: "bl", EndUser: user, Kind: "consent", ID: string(consent.Health)},
			MinValidEpoch: uint64(now.UnixMicro()), RevokedAt: now, UpdatedAt: now, Reason: "sim",
		})
		if !errors.Is(err, revocation.ErrDeleted) {
			return fmt.Errorf("invariant: revocation write during deletion returned %v", err)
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
			if exists, err := w.stores.Budgets.HasEndUser(ctx, "bl", user); err != nil || exists {
				return fmt.Errorf("invariant: late budget survived recheck: %v, %v", exists, err)
			}
			w.Stats.LateBudgetsWithdrawn++
		} else {
			if exists, err := w.stores.Revocations.HasEndUser(ctx, "bl", user); err != nil || exists {
				return fmt.Errorf("invariant: late revocation survived recheck: %v, %v", exists, err)
			}
			w.Stats.LateRevocationsWithdrawn++
		}
	}
	w.Stats.EndUserBarrierWithdrawn++
	return nil
}

type tierWriterCrash struct{}

// crashTierWriter 在存储提交后直接中断调用栈，不执行 Service 的写后复查。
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
	_, err = w.svc.PutTier(ctx, "bl", user, "pro")
	return fmt.Errorf("invariant: tier writer did not crash: %v", err)
}

func (w *World) deleteWithEndUserWrite(user string) error {
	// 新增场景只用独立随机流；原六种写入完整保留原抽样顺序及分支内部的抽样。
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
		_, err := w.svc.DeleteEndUser(ctx, "bl", user)
		return err
	}
	// 注销发生在存储落盘之前或之后；第三种顺序覆盖注销返回后新到达的请求。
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
	switch w.rng.IntN(6) {
	case 0:
		_, err = w.svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: user, Agent: "sim"})
		want = service.ErrNotFound
	case 1:
		w.meter.Speech(ctx, usage.Scope{BusinessLine: "bl", EndUser: user}, id, "sim@1", "sim/m", 1, 0, w.clock.Now())
		rows, e := w.usage.Report(ctx, usage.Query{BusinessLine: "bl", EndUser: user, To: w.clock.Now().Add(time.Hour), GroupBy: usage.ByEndUser})
		if e != nil || len(rows) != 0 {
			return fmt.Errorf("invariant: late usage was not anonymized: %v", e)
		}
	case 2, 3:
		_, err = w.hub.Connect(ctx, &v1.Hello{NodeId: id, BusinessLine: "bl", EndUser: user, Label: "late", ClientOnly: w.chance(0.5), PushPlatform: "sim", PushToken: "late-token"})
		want = node.ErrNotFound
	case 4:
		maxPerUser := w.memories.Policy.MaxPerUser
		w.memories.Policy.MaxPerUser = 1 << 20
		_, err = w.memories.Save(ctx, memory.SaveRequest{BusinessLine: "bl", EndUser: user, CallID: id, Category: "preference", Content: "偏好迟到写入 " + id})
		w.memories.Policy.MaxPerUser = maxPerUser
		want = memory.ErrNotFound
	case 5:
		from, to := "bl", "other"
		if w.chance(0.5) {
			from, to = to, from
		}
		_, err = w.memories.CreateGrant(ctx, user, from, to, []memory.Category{"preference"}, time.Time{})
		want = memory.ErrNotFound
	}
	if want != nil && !errors.Is(err, want) {
		return fmt.Errorf("invariant: write during account deletion returned %v, want %v", err, want)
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
		_, err := w.svc.DeleteEndUser(ctx, "bl", user)
		return err
	}
	// 崩溃固定发生在首次清理之后落盘，其他写入顺序独立于旧场景抽样。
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
		if tier, err := w.stores.Tiers.Get(ctx, "bl", user); err != nil || tier != "pro" {
			return fmt.Errorf("invariant: skipped recheck left no late tier: %q, %v", tier, err)
		}
	} else {
		interleaved := w.endUserWriteHook != nil
		if _, err := w.svc.PutTier(ctx, "bl", user, "pro"); !errors.Is(err, service.ErrNotFound) {
			return fmt.Errorf("invariant: tier write during deletion returned %v", err)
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

// deleteWithConsentWrite 让同意的登记与注销交错（ADR-0022）：登记"先查、后复查"屏障，注销之后不能留下同意记录。
func (w *World) deleteWithConsentWrite(user string) error {
	ctx := context.Background()
	remove := func() error {
		_, err := w.svc.DeleteEndUser(ctx, "bl", user)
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
	if _, err := w.svc.PutConsent(ctx, "bl", user, consent.Health); !errors.Is(err, service.ErrNotFound) {
		return fmt.Errorf("invariant: consent write during deletion returned %v", err)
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
	at, err := w.stores.Consents.Get(context.Background(), "bl", user, consent.Health)
	return !at.IsZero(), err
}

func (w *World) checkEndUserDeleted(final bool) error {
	ctx := context.Background()
	for _, user := range w.deletedUsers {
		for _, part := range w.stores.Shards() {
			if exists, err := part.Revocations.HasEndUser(ctx, "bl", user); exists || err != nil {
				return fmt.Errorf("invariant: deleted account retains revocations: %v, %v", exists, err)
			}
			if exists, err := part.Budgets.HasEndUser(ctx, "bl", user); exists || err != nil {
				return fmt.Errorf("invariant: deleted account retains budgets: %v, %v", exists, err)
			}
		}
		b, err := w.deletions.GetEndUser(ctx, "bl", user)
		if errors.Is(err, lifecycle.ErrNotFound) {
			// 模拟注销后换新 ID；原 ID 的屏障移除后不能留下崩溃写入。
			if tier, err := w.stores.Tiers.Get(ctx, "bl", user); err != nil || tier != "" {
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
			if tier, err := w.stores.Tiers.Get(ctx, "bl", user); err != nil || tier != "" {
				return errors.New("invariant: deleted account still has a tier")
			}
		}
		if ok, err := w.consented(user); err != nil || ok {
			return errors.New("invariant: deleted account still has a consent")
		}
		if ids, err := w.index.IDsOf(ctx, "bl", user); err != nil || len(ids) != 0 {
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
		if nodes, err := part.Dir.List(ctx, node.Scope{BusinessLine: "bl", EndUser: user}); err != nil || len(nodes) != 0 {
			return fmt.Errorf("invariant: deleted account still has nodes: %v", err)
		}
		inbox := part.Inbox.(interface {
			HasEndUser(context.Context, string) (bool, error)
		})
		if has, err := inbox.HasEndUser(ctx, user); err != nil || has {
			return fmt.Errorf("invariant: deleted account still has inbox calls or versions: %v, %v", has, err)
		}
		if devices, err := part.Push.List(ctx, "bl", user); err != nil || len(devices) != 0 {
			return fmt.Errorf("invariant: deleted account still has push devices: %v", err)
		}
		if memories, err := part.Memories.List(ctx, user, []memory.Scope{{BusinessLine: "bl"}}, memory.Everything, 1); err != nil || len(memories) != 0 {
			return fmt.Errorf("invariant: deleted account still has memories: %v", err)
		}
		if audit, err := part.Memories.InternalAccesses(ctx, user, "bl", time.Time{}, 1); err != nil || len(audit) != 0 {
			return fmt.Errorf("invariant: deleted account still has internal memory audit: %d, %v", len(audit), err)
		}
		if grants, err := part.Grants.List(ctx, user, "bl"); err != nil || len(grants) != 0 {
			return fmt.Errorf("invariant: deleted account still has grants: %v", err)
		}
		from, to := time.Unix(0, 0), w.clock.Now().Add(time.Hour)
		if rows, err := part.Usage.Report(ctx, usage.Query{BusinessLine: "bl", EndUser: user, From: from, To: to, GroupBy: usage.ByEndUser}); err != nil || len(rows) != 0 {
			return fmt.Errorf("invariant: deleted account still has named usage entries: %v", err)
		}
		if cost, err := part.Usage.Spent(ctx, "bl", user, from, to); err != nil || cost != 0 {
			return fmt.Errorf("invariant: deleted account still has named usage totals: %v, %v", cost, err)
		}
	}
	return nil
}

func (w *World) fingerprintEndUsers(h io.Writer) {
	// 真实键、对象 ID 和当前归属参与差分；只比较日志会漏掉索引与匿名用量的变化。
	ctx := context.Background()
	for _, user := range append(slices.Clone(w.users), w.deletedUsers...) {
		cursor := ""
		for {
			rows, next, err := w.index.ListStable(ctx, "bl", user, cursor, 200)
			for _, row := range rows {
				fmt.Fprintf(h, "index:%s|%s|%s;", row.ID, row.EndUser, row.BusinessLine)
			}
			fmt.Fprintf(h, "index-error:%v;", err)
			if err != nil || next == "" {
				break
			}
			cursor = next
		}
		memories, err := w.stores.Memories.List(ctx, user, []memory.Scope{{BusinessLine: "bl"}}, memory.Everything, 1<<20)
		for _, m := range memories {
			fmt.Fprintf(h, "memory:%s|%s|%s|%s|%s;", m.ID, m.EndUser, m.BusinessLine, m.SourceCall, m.SupersededBy)
		}
		fmt.Fprintf(h, "memory-error:%v;", err)
		audit, err := w.stores.Memories.InternalAccesses(ctx, user, "bl", time.Time{}, 1<<20)
		entries := make([]string, 0, len(audit))
		for _, a := range audit {
			entries = append(entries, fmt.Sprintf("%s|%s|%s|%s|%d", a.MemoryID, a.Reader, a.SessionID, a.RunID, a.At.UnixMicro()))
		}
		slices.Sort(entries)
		fmt.Fprintf(h, "memory-internal-audit:%v|%v;", entries, err)
		grants, err := w.stores.Grants.List(ctx, user, "bl")
		for _, g := range grants {
			fmt.Fprintf(h, "grant:%s|%s|%s|%s|%v;", g.ID, g.EndUser, g.From, g.To, g.RevokedAt)
		}
		fmt.Fprintf(h, "grant-error:%v;", err)
		revocations, rerr := w.stores.Revocations.HasEndUser(ctx, "bl", user)
		budgets, berr := w.stores.Budgets.HasEndUser(ctx, "bl", user)
		fmt.Fprintf(h, "revocations:%s|%v|%v;budgets:%v|%v;", user, revocations, rerr, budgets, berr)
	}
	rows, err := w.stores.Usage.Report(ctx, usage.Query{BusinessLine: "bl", To: time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC), GroupBy: usage.ByEndUser})
	fmt.Fprintf(h, "usage:%v|%v;", rows, err)
	if w.opts.Tiers {
		for _, user := range append(slices.Clone(w.users), w.deletedUsers...) {
			tier, err := w.stores.Tiers.Get(context.Background(), "bl", user)
			fmt.Fprintf(h, "tier:%s|%s|%v;", user, tier, err)
			// 只比较有无：PostgreSQL 的时间精度是微秒。
			ok, err := w.consented(user)
			fmt.Fprintf(h, "consent:%s|%v|%v;", user, ok, err)
		}
	}
	for _, user := range w.deletedUsers {
		b, err := w.deletions.GetEndUser(context.Background(), "bl", user)
		if err != nil {
			fmt.Fprint(h, "barrier missing;")
			continue
		}
		fmt.Fprintf(h, "%s|%s|%v|%d|%d|%d|%d;", b.BusinessLine, b.RequestID, b.Sealed, b.RequestedAt.UnixNano(), b.Revision, b.CompletedAt.UnixNano(), b.ExpiresAt.UnixNano())
		for _, sid := range slices.Sorted(slices.Values(b.Sessions)) {
			fmt.Fprint(h, sid, ";")
		}
	}
}

// expireEndUserBarriers 保证普通种子也走过宽限期，不依赖随机拨钟恰好超过一天。
func (w *World) expireEndUserBarriers() error {
	ctx := context.Background()
	until := w.clock.Now()
	for _, user := range w.deletedUsers {
		b, err := w.deletions.GetEndUser(ctx, "bl", user)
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
	// PruneEndUsers 每轮最多 100 条，逐批清理到所有已完成的注销都越过屏障。
	for round := 0; round <= len(w.deletedUsers)/100; round++ {
		if err := w.janitors[0].Sweep(ctx); err != nil {
			return err
		}
	}
	for _, user := range w.deletedUsers {
		if _, err := w.deletions.GetEndUser(ctx, "bl", user); !errors.Is(err, lifecycle.ErrNotFound) {
			return fmt.Errorf("invariant: expired account deletion barrier remains: %v", err)
		}
		if w.crashedTierUsers[user] {
			w.Stats.TierCrashRecoveries++
		}
	}
	return w.checkEndUserDeleted(true)
}
