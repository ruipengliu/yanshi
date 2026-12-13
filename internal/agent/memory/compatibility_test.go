package memory_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"yanshi/internal/agent/memory"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/ids"
	kernelmemory "yanshi/internal/memory"
	"yanshi/internal/pg"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/policy"
)

func TestMemoryCompatibilityDualRead(t *testing.T) {
	const owner, reader, user = "owner", "reader", "u"
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 12, 1, 4, 0, 0, 0, time.UTC))
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			stores := app.Memory(clk)
			if backend == "postgres" {
				pool, _ := pgtest.Fresh(t)
				stores = app.Postgres(pool, nil, clk)
			}
			domain := "shared"
			core := app.NewCore(stores, app.Options{
				Clock: clk, HealthAllowed: func(line string) bool { return line == owner },
				IdentityDomain: func(line string) (string, bool) {
					if line == owner {
						return "shared", true
					}
					return domain, line == reader
				},
			})
			now := clk.Now()
			old := now.Add(-time.Hour)
			for _, m := range []*memory.Memory{
				{ID: "local", BusinessLine: reader, Category: memory.Preference, Content: "偏好绿茶"},
				{ID: "local-history", BusinessLine: reader, Category: memory.Preference, Content: "偏好红茶", SupersededBy: "local", SupersededAt: now},
				{ID: "local-expired", BusinessLine: reader, Category: memory.Plan, Content: "出差", ValidUntil: now},
				{ID: "remote", BusinessLine: owner, Category: memory.Preference, Content: "偏好绿茶"},
				{ID: "remote-history", BusinessLine: owner, Category: memory.Preference, Content: "以前喝红茶", SupersededBy: "remote", SupersededAt: now},
				{ID: "health", BusinessLine: owner, Category: memory.Health, Content: "花生过敏"},
				{ID: "health-history", BusinessLine: owner, Category: memory.Relationship, Content: "花生过敏", SupersededBy: "health", SupersededAt: now},
				{ID: "excluded-category", BusinessLine: owner, Category: memory.Interest, Content: "喜欢茶"},
				{ID: "source-deleted", BusinessLine: reader, Category: memory.Plan, Content: "出差", SourceSession: "ses_v1_000_000_delete"},
			} {
				m.EndUser, m.CreatedAt, m.UpdatedAt = user, old, old
				if m.ID == "remote" {
					m.UpdatedAt = now
				}
				if err := stores.Memories.Put(ctx, m, nil); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := core.Service.PutConsent(ctx, owner, user, consent.Health); err != nil {
				t.Fatal(err)
			}
			grant, err := core.Memory.CreateGrant(ctx, user, owner, reader, []memory.Category{memory.Preference, memory.Health}, time.Time{})
			if err != nil {
				t.Fatal(err)
			}

			// 冻结旧查询在此授权视图的候选顺序、日期及历史可见性。
			check := func(name string, history bool, ids ...string) {
				t.Helper()
				search := core.Memory.Search
				if history {
					search = core.Memory.SearchHistory
				}
				got, err := search(ctx, user, reader, "偏好绿茶", 10)
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				want := legacyMemoryHits(t, now, ids)
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("%s: hits %v, want %v", name, hitIDs(got), ids)
				}
			}
			check("召回", false, "remote", "local", "health", "source-deleted")
			check("历史", true, "remote", "local", "local-history", "health", "local-expired", "source-deleted")
			domain = "separate"
			if _, err := core.Memory.CreateGrant(ctx, user, owner, reader, []memory.Category{memory.Health}, time.Time{}); !errors.Is(err, memory.ErrRejected) {
				t.Fatalf("不同身份域创建授权: %v", err)
			}
			check("身份域变更", false, "local", "source-deleted")
			domain = "shared"

			if _, err := core.Service.DeleteConsent(ctx, owner, user, consent.Health); err != nil {
				t.Fatal(err)
			}
			check("同意撤回", false, "remote", "local", "source-deleted")
			if _, err := core.Memory.Save(ctx, memory.SaveRequest{BusinessLine: owner, EndUser: user, Category: memory.Health, Content: "花生过敏"}); !errors.Is(err, memory.ErrRejected) {
				t.Fatalf("撤回后写入: %v", err)
			}
			n, err := core.Memory.ConsentPurger(consent.Health)(ctx, owner, user)
			if err != nil || n != 2 {
				t.Fatalf("清除 %d 条，错误 %v，旧路径清除健康条目和改类前的历史共 2 条", n, err)
			}
			if err := core.Memory.Forget(ctx, reader, user, "remote"); !errors.Is(err, memory.ErrNotFound) {
				t.Fatalf("跨线删除: %v", err)
			}
			if err := core.Memory.RevokeGrant(ctx, user, owner, grant.ID); err != nil {
				t.Fatal(err)
			}
			if err := core.Memory.ForgetSession(ctx, "ses_v1_000_000_delete"); err != nil {
				t.Fatal(err)
			}
			check("清除后召回", false, "local")
			check("清除后历史", true, "local", "local-history", "local-expired")
			got, err := stores.Memories.List(ctx, user, []memory.Scope{{BusinessLine: owner}}, memory.Everything, 10)
			if err != nil {
				t.Fatal(err)
			}
			var ids []string
			for _, m := range got {
				ids = append(ids, m.ID)
			}
			if !slices.Equal(ids, []string{"remote", "excluded-category", "remote-history"}) {
				t.Fatalf("原所属方的清除结果: %v", ids)
			}
		})
	}
}

// legacyMemoryHits 冻结迁移前的正文、归属、排序和历史字段，独立于被测存储。
func legacyMemoryHits(t *testing.T, now time.Time, ids []string) []memory.Hit {
	t.Helper()
	rows := map[string]memory.Memory{
		"local":          {BusinessLine: "reader", Category: "preference", Content: "偏好绿茶"},
		"local-history":  {BusinessLine: "reader", Category: "preference", Content: "偏好红茶", SupersededBy: "local", SupersededAt: now},
		"local-expired":  {BusinessLine: "reader", Category: "plan", Content: "出差", ValidUntil: now},
		"remote":         {BusinessLine: "owner", Category: "preference", Content: "偏好绿茶", UpdatedAt: now},
		"health":         {BusinessLine: "owner", Category: "health", Content: "花生过敏"},
		"source-deleted": {BusinessLine: "reader", Category: "plan", Content: "出差", SourceSession: "ses_v1_000_000_delete"},
	}
	scores := map[string]float64{"local": 1, "remote": 1, "local-history": 1.0 / 3}
	want := make([]memory.Hit, 0, len(ids))
	for _, id := range ids {
		m, ok := rows[id]
		if !ok {
			t.Fatalf("旧结果未冻结 ID %s", id)
		}
		m.ID, m.EndUser, m.CreatedAt = id, "u", now.Add(-time.Hour)
		if m.UpdatedAt.IsZero() {
			m.UpdatedAt = m.CreatedAt
		}
		want = append(want, memory.Hit{Memory: &m, Score: scores[id], Recorded: "2026-12-01"})
	}
	return want
}

func hitIDs(hits []memory.Hit) []string {
	var out []string
	for _, hit := range hits {
		out = append(out, hit.ID)
	}
	return out
}

func TestMemoryRejectsConsentSourceReassignment(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, HealthAllowed: func(string) bool { return true }})
	for _, line := range []string{"owner", "external"} {
		if _, err := core.Service.PutConsent(ctx, line, "u", consent.Health); err != nil {
			t.Fatal(err)
		}
	}
	writeLabels := []string{"consent:health", "sensitivity:health", policy.NoThirdPartyA2A}
	labels := policy.DeclareConsentLabels(writeLabels, "external")
	req := memory.SaveRequest{BusinessLine: "owner", EndUser: "u", Category: memory.Health, Content: "对花生过敏"}
	if _, err := core.Memory.Save(policy.WithWriteContext(ctx, "", "", labels), req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("兼容表不能记录外部声明方，写入应拒绝: %v", err)
	}
	req.Category, req.Content = memory.Preference, "喜欢绿茶"
	if _, err := core.Memory.Save(policy.WithWriteContext(ctx, "", "", labels), req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("改用普通类别丢失敏感标签，写入应拒绝: %v", err)
	}
	if rows, err := core.Memory.List(ctx, "owner", "u", "", "", true, 10); err != nil || len(rows) != 0 {
		t.Fatalf("拒绝的写入留下了记录: %v, %v", rows, err)
	}
	req.Category, req.Content = memory.Health, "对花生过敏"
	labels = policy.DeclareConsentLabels(writeLabels, "owner")
	if _, err := core.Memory.Save(policy.WithWriteContext(ctx, "", "", labels), req); err != nil {
		t.Fatalf("A2A 专用标签不应阻止来源同意已核验的记忆写入: %v", err)
	}
}

func TestUnknownPGMemoryCategoryIsNotRecalled(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	pool, _ := pgtest.Fresh(t)
	stores := app.Postgres(pool, nil, clk)
	core := app.NewCore(stores, app.Options{Clock: clk})
	if err := stores.Memories.Put(ctx, &memory.Memory{ID: "old", BusinessLine: "owner", EndUser: "u",
		Category: "retired_sensitive", Content: "旧类别正文", CreatedAt: clk.Now(), UpdatedAt: clk.Now()}, nil); err != nil {
		t.Fatal(err)
	}
	if rows, err := core.Memory.Search(ctx, "u", "owner", "", 10); err != nil || len(rows) != 0 {
		t.Fatalf("未知类别进入召回 %v，%v", rows, err)
	}
	_, resolve := core.Memory.Authority.OpenRecall(ctx, kernelmemory.Subject{BusinessLine: "owner", EndUser: "u"})
	if rows, _, err := resolve([]string{"old"}, 10); err != nil || len(rows) != 0 {
		t.Fatalf("按 ID 核验放过未知类别 %v，%v", rows, err)
	}
}

func TestReplacementRejectsDuplicateWithWeakerLabels(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	stores := app.Memory(clk)
	core := app.NewCore(stores, app.Options{Clock: clk, HealthAllowed: func(string) bool { return true }})
	if _, err := core.Service.PutConsent(ctx, "owner", "u", consent.Health); err != nil {
		t.Fatal(err)
	}
	for _, row := range []memory.Memory{
		{ID: "prior", BusinessLine: "owner", EndUser: "u", Category: memory.Health, Content: "对芒果过敏"},
		{ID: "plain", BusinessLine: "owner", EndUser: "u", Category: memory.Profile, Content: "对花生过敏"},
	} {
		row.CreatedAt, row.UpdatedAt = clk.Now(), clk.Now()
		if err := stores.Memories.Put(ctx, &row, nil); err != nil {
			t.Fatal(err)
		}
	}
	_, err := core.Memory.Save(ctx, memory.SaveRequest{BusinessLine: "owner", EndUser: "u", Category: memory.Health,
		Content: "对花生过敏", Replaces: "prior"})
	if !errors.Is(err, memory.ErrRejected) {
		t.Fatalf("替换选择低敏感度重复行 %v", err)
	}
	for _, id := range []string{"prior", "plain"} {
		row, err := stores.Memories.Get(ctx, "u", id)
		if err != nil || row.SupersededBy != "" || !row.SupersededAt.IsZero() {
			t.Fatalf("已拒绝的替换修改了 %s，错误 %v", id, err)
		}
	}
}

func TestHistoryAndForgetAcrossMemoryCategories(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1800000000, 0))
	stores := app.Memory(clk)
	core := app.NewCore(stores, app.Options{Clock: clk, HealthAllowed: func(string) bool { return true }})
	if _, err := core.Service.PutConsent(ctx, "owner", "u", consent.Health); err != nil {
		t.Fatal(err)
	}
	for _, row := range []memory.Memory{
		{ID: "old", BusinessLine: "owner", Category: memory.Profile, Content: "最早的普通记录", SupersededBy: "middle"},
		{ID: "middle", BusinessLine: "owner", Category: memory.Relationship, Content: "改类前的普通记录", SupersededBy: "health"},
		{ID: "health", BusinessLine: "owner", Category: memory.Health, Content: "用户花生过敏"},
		{ID: "outside", BusinessLine: "other", Category: memory.Profile, Content: "其他业务线", SupersededBy: "health"},
	} {
		row.EndUser, row.CreatedAt, row.UpdatedAt = "u", clk.Now(), clk.Now()
		if err := stores.Memories.Put(ctx, &row, nil); err != nil {
			t.Fatal(err)
		}
	}
	var seen policy.TaintContext
	reader := core.Memory.Reader(policy.WithDisclosureSink(ctx, func(t policy.TaintContext) { seen = policy.Merge(seen, t) }),
		kernelmemory.Subject{BusinessLine: "owner", EndUser: "u"})
	if hits, err := reader.Read([]string{"old"}, true); err != nil || len(hits) != 1 ||
		!slices.Equal(seen.ConsentOrigins, []policy.ConsentOrigin{{Kind: consent.Health, BusinessLine: "owner"}}) {
		t.Fatalf("历史未继承后继的同意条件 %v，%v，%+v", hits, err, seen)
	}
	if _, err := core.Service.DeleteConsent(ctx, "owner", "u", consent.Health); err != nil {
		t.Fatal(err)
	}
	if hits, err := core.Memory.SearchHistory(ctx, "u", "owner", "", 10); err != nil || len(hits) != 0 {
		t.Fatalf("撤回后本线仍读取历史 %v，%v", hitIDs(hits), err)
	}
	if err := core.Memory.Forget(ctx, "owner", "u", "health"); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"old", "middle", "health"} {
		if _, err := stores.Memories.Get(ctx, "u", id); !errors.Is(err, memory.ErrNotFound) {
			t.Fatalf("Forget 后存留 %s：%v", id, err)
		}
	}
	if _, err := stores.Memories.Get(ctx, "u", "outside"); err != nil {
		t.Fatalf("跨主体误删 %v", err)
	}
}

func TestPGMemoryCategoryReplacementCommitsAtomically(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	clk := clock.NewFake(time.Unix(1800000000, 0))
	stores := app.Postgres(pool, nil, clk)
	core := app.NewCore(stores, app.Options{Clock: clk, HealthAllowed: func(string) bool { return true }})
	if _, err := core.Service.PutConsent(ctx, "owner", "u", consent.Health); err != nil {
		t.Fatal(err)
	}
	const content = "用户对花生过敏"
	if err := stores.Memories.Put(ctx, &memory.Memory{ID: "old", BusinessLine: "owner", EndUser: "u", Category: memory.Profile,
		Content: content, CreatedAt: clk.Now(), UpdatedAt: clk.Now()}, nil); err != nil {
		t.Fatal(err)
	}
	sid, err := ids.Random().Session("u")
	if err != nil {
		t.Fatal(err)
	}
	req := memory.SaveRequest{BusinessLine: "owner", EndUser: "u", SessionID: sid, CallID: "upgrade", Category: memory.Health, Content: content}
	newID, err := memory.CallMemoryID(req)
	if err != nil {
		t.Fatal(err)
	}
	for _, constraint := range []string{`id <> 'old' OR superseded_by = ''`, `category <> 'health'`} {
		if _, err := pool.Exec(ctx, `ALTER TABLE memories ADD CONSTRAINT interruption CHECK (`+constraint+`)`); err != nil {
			t.Fatal(err)
		}
		if _, err := core.Memory.Save(ctx, req); err == nil {
			t.Fatal("故障未阻断两步写入")
		}
		if row, err := stores.Memories.Get(ctx, "u", "old"); err != nil || row.SupersededBy != "" {
			t.Fatalf("部分写入使旧行失效 %v，%v", row, err)
		}
		if row, err := stores.Memories.Get(ctx, "u", newID); !errors.Is(err, memory.ErrNotFound) {
			t.Fatalf("部分写入留下新行 %v，%v", row, err)
		}
		if _, err := pool.Exec(ctx, `ALTER TABLE memories DROP CONSTRAINT interruption`); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if row, err := core.Memory.Save(ctx, req); err != nil || row.ID != newID {
			t.Fatalf("同调用重试 %v，%v", row, err)
		}
	}
	if hits, err := core.Memory.Search(ctx, "u", "owner", "", 10); err != nil || !slices.Equal(hitIDs(hits), []string{newID}) {
		t.Fatalf("重试后仍召回旧行 %v，%v", hitIDs(hits), err)
	}
	if n, err := core.Memory.ConsentPurger(consent.Health)(ctx, "owner", "u"); err != nil || n != 2 {
		t.Fatalf("清除未找到完整替换链 %d，%v", n, err)
	}
}

func TestPGForgetWaitsForConcurrentReplacement(t *testing.T) {
	pool, _ := pgtest.Fresh(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	clk := clock.NewFake(time.Unix(1800000000, 0))
	stores := app.Postgres(pool, nil, clk)
	core := app.NewCore(stores, app.Options{Clock: clk})
	old := &memory.Memory{ID: "old", BusinessLine: "owner", EndUser: "u", Category: memory.Profile, Content: "旧记忆",
		CreatedAt: clk.Now(), UpdatedAt: clk.Now()}
	if err := stores.Memories.Put(ctx, old, nil); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	next := *old
	next.ID, next.Content = "next", "新记忆"
	if err := stores.Memories.PutReplacing(pg.WithTx(ctx, pool, tx), &next, nil, old, clk.Now()); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- core.Memory.Forget(ctx, "owner", "u", old.ID) }()
	blockerPID := int32(tx.Conn().PgConn().PID())
	for {
		var waiting bool
		err := pool.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM pg_stat_activity WHERE wait_event = 'advisory' AND $1 = ANY(pg_blocking_pids(pid)))`, blockerPID).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("替换未提交时 Forget 已返回：%v", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{old.ID, next.ID} {
		if _, err := stores.Memories.Get(ctx, "u", id); !errors.Is(err, memory.ErrNotFound) {
			t.Fatalf("Forget 后仍有 %s：%v", id, err)
		}
	}
}

// 访问审计与整链删除共用 EndUser 咨询锁：审计先在咨询锁上等待，不会与删除按相反顺序锁住 Memory 行。
func TestPGAccessAuditSerializesWithChainChanges(t *testing.T) {
	pool, _ := pgtest.Fresh(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	clk := clock.NewFake(time.Unix(1800000000, 0))
	stores := app.Postgres(pool, nil, clk)
	var mems []*memory.Memory
	for _, id := range []string{"a", "b"} {
		m := &memory.Memory{ID: id, BusinessLine: "owner", EndUser: "u", Category: memory.Profile, Content: "记忆" + id,
			CreatedAt: clk.Now(), UpdatedAt: clk.Now()}
		if err := stores.Memories.Put(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
		mems = append(mems, m)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	next := *mems[1]
	next.ID, next.Content = "b2", "新记忆"
	if err := stores.Memories.PutReplacing(pg.WithTx(ctx, pool, tx), &next, nil, mems[1], clk.Now()); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		// 审计批次按与删除相反的顺序引用两条 Memory。
		done <- stores.Memories.RecordAccess(ctx, []memory.Access{
			{MemoryID: "b", Owner: "owner", EndUser: "u", Reader: "owner", At: clk.Now()},
			{MemoryID: "a", Owner: "owner", EndUser: "u", Reader: "owner", At: clk.Now()},
		})
	}()
	blockerPID := int32(tx.Conn().PgConn().PID())
	for {
		var waiting bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM pg_stat_activity WHERE wait_event = 'advisory' AND $1 = ANY(pg_blocking_pids(pid)))`, blockerPID).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("换链未提交时审计已返回：%v", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

type pauseFirstEmbedding struct {
	called atomic.Bool
	ready  chan struct{}
	resume chan struct{}
}

func (p *pauseFirstEmbedding) Embed(ctx context.Context, _ string, _ []string) ([][]float32, error) {
	if p.called.CompareAndSwap(false, true) {
		close(p.ready)
		select {
		case <-p.resume:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return [][]float32{{1, 0}}, nil
}

func TestPGLateMemoryInsertCannotReviveUpgrade(t *testing.T) {
	for _, upgrade := range []bool{false, true} {
		name := "same-content"
		if upgrade {
			name = "superseded"
		}
		t.Run(name, func(t *testing.T) {
			pool, _ := pgtest.Fresh(t)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			clk := clock.NewFake(time.Unix(1800000000, 0))
			stores := app.Postgres(pool, nil, clk)
			gate := &pauseFirstEmbedding{ready: make(chan struct{}), resume: make(chan struct{})}
			core := app.NewCore(stores, app.Options{Clock: clk, HealthAllowed: func(string) bool { return true },
				Embedder: gate, EmbedModel: "test/embed"})
			if _, err := core.Service.PutConsent(ctx, "owner", "u", consent.Health); err != nil {
				t.Fatal(err)
			}
			req := memory.SaveRequest{BusinessLine: "owner", EndUser: "u", CallID: "same", Category: memory.Profile, Content: "固定就诊时间"}
			type result struct {
				row *memory.Memory
				err error
			}
			done := make(chan result, 1)
			go func() {
				row, err := core.Memory.Save(ctx, req)
				done <- result{row, err}
			}()
			select {
			case <-gate.ready:
			case early := <-done:
				t.Fatalf("迟到执行未进入嵌入：%v", early.err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			clk.Advance(time.Second)
			first, err := core.Memory.Save(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			var successor string
			if upgrade {
				health := req
				health.CallID, health.Category = "upgrade", memory.Health
				next, err := core.Memory.Save(ctx, health)
				if err != nil {
					t.Fatal(err)
				}
				successor = next.ID
			}
			close(gate.resume)
			late := <-done
			if upgrade {
				if !errors.Is(late.err, memory.ErrRejected) || late.row != nil {
					t.Fatalf("已升级行的迟到写入 = %v，%v", late.row, late.err)
				}
			} else if late.err != nil || late.row == nil || late.row.ID != first.ID || !late.row.CreatedAt.Equal(first.CreatedAt) {
				t.Fatalf("同内容竞争未幂等返回：%v，%v", late.row, late.err)
			}
			if got, err := stores.Memories.Get(ctx, "u", first.ID); err != nil ||
				got.SupersededBy != successor || got.Category != req.Category || !got.CreatedAt.Equal(first.CreatedAt) {
				t.Fatalf("迟到写入改动了原记录：%v，%v", got, err)
			}
			if upgrade {
				hits, err := core.Memory.Search(ctx, "u", "owner", "", 10)
				if err != nil || !slices.Equal(hitIDs(hits), []string{successor}) {
					t.Fatalf("升级后的召回 = %v，%v", hitIDs(hits), err)
				}
			}
		})
	}
}
