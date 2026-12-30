package wiring_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/pg/reshard"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func pickReshardPair(t *testing.T, match func(int) bool) (user, sid string, slot int) {
	t.Helper()
	for i := range 20000 {
		cand := fmt.Sprintf("u_%d", i)
		if match(shard.Hash(cand)) {
			user = cand
			break
		}
	}
	if user == "" {
		t.Fatal("failed to pick matching user")
	}
	gen := ids.Random()
	for range 20000 {
		cand, err := gen.Session(user)
		if err != nil {
			t.Fatal(err)
		}
		s, err := shard.SessionSlotOf(cand)
		if err != nil {
			t.Fatal(err)
		}
		if match(s) {
			return user, cand, s
		}
	}
	t.Fatal("failed to pick matching session")
	return "", "", 0
}

func TestOnlineSlotMigrationAndHotSwap(t *testing.T) {
	ctx := t.Context()
	p0, n0 := pgtest.Fresh(t)
	p1, n1 := pgtest.Fresh(t)
	now := time.Unix(1700000000, 0).UTC()
	clk := clock.NewFake(now)

	locV1, err := shard.ParseDeployment([]byte(`{
		"version": "v1",
		"table": {"shards": [0, 1], "ranges": [{"first": 0, "last": 511, "shard": 0}, {"first": 512, "last": 1023, "shard": 1}]}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	parts := map[int]wiring.Stores{
		0: pgwiring.PostgresShard(p0, n0, clk, locV1, 0),
		1: pgwiring.PostgresShard(p1, n1, clk, locV1, 1),
	}
	stores, err := wiring.Sharded(ctx, locV1, parts, wiring.ShardOptions{})
	if err != nil {
		t.Fatal(err)
	}
	artSvc := &artifact.Service{Meta: stores.ArtifactMeta, Deletions: stores.Deletions}

	// 迁出槽位落在 0..127，保留槽位落在 128..511（同属源分片 0）。
	userMove, sidMove, slotMove := pickReshardPair(t, func(s int) bool { return s < 128 })
	userKeep, sidKeep, _ := pickReshardPair(t, func(s int) bool { return s >= 128 && s < 512 })
	moveSlots := []int{slotMove}
	if uSlot := shard.Hash(userMove); uSlot != slotMove {
		moveSlots = append(moveSlots, uSlot)
	}

	artID, err := ids.WithSession("art", "keep", sidMove)
	if err != nil {
		t.Fatal(err)
	}
	artDelID, err := ids.WithSession("art", "del", sidMove)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := shard.SlotOf(artID); err != nil || got != slotMove {
		t.Fatalf("artifact slot = %d err=%v, want %d", got, err, slotMove)
	}

	// 写入事件、会话索引、工件元数据与父子外键记录。
	for _, tc := range []struct {
		user string
		sid  string
	}{
		{userMove, sidMove},
		{userKeep, sidKeep},
	} {
		if _, err := stores.Log.Append(ctx, lifecycle.SessionOnly(tc.sid), 0, nil, &v2.Event{
			Id:      "ev1",
			Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "bl", EndUser: tc.user}},
		}); err != nil {
			t.Fatal(err)
		}
		ok, err := stores.Index.Put(ctx, &lifecycle.Session{
			ID: tc.sid, BusinessLine: "bl", EndUser: tc.user, TargetID: "a1", CreatedAt: now, LastInputAt: now,
		})
		if err != nil || !ok {
			t.Fatalf("Index.Put(%s) = %v, %v", tc.sid, ok, err)
		}
		pool := p0
		if _, err := pool.Exec(ctx, `
			INSERT INTO effects (
				session_id, effect_id, exec_id, adapter_id, capability_id, capability_version,
				idempotency_mode, idempotency_window_seconds, reconcile_mode, cancel_mode,
				dispatch_stage, outcome_knowledge, cancel_disposition, params_sha256, projection_sha256,
				approval_proof_id, approval_consumed, delivery_no, dispatch_epoch, recipient, resource,
				compensation_of, reconcile_until, reconcile_claim, last_retry_claim, accepts_late_evidence,
				updated_at, created_at
			) VALUES (
				$1, 'eff-live', 'exec-1', 'adp', 'cap', 'v1',
				1, 60, 1, 0,
				'dispatch_started', 'unknown', 'none', repeat('a', 64), repeat('b', 64),
				'', false, 1, 1, 'rcpt', 'res',
				'', $2, 0, 0, false,
				$3, $3
			)`, tc.sid, now.Add(time.Hour), now); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO effect_receipts (
				session_id, effect_id, receiver_receipt_id, dispatch_epoch,
				outcome_knowledge, cancel_disposition, evidence_ref, created_at
			) VALUES ($1, 'eff-live', 'rcpt-live', 1, 'unknown', 'none', 'ev-ref', $2)`,
			tc.sid, now); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO execution_budgets (
				business_line, end_user, root_exec_id, root_session_id,
				limits_json, consumed_json, reserved_json, created_at, updated_at
			) VALUES ('bl', $1, 'root-1', $2, '{}', '{}', '{}', $3, $3)`,
			tc.user, tc.sid, now); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO budget_reservations (
				business_line, end_user, root_exec_id, effect_id, dimension, session_id,
				reserved_amount, state, created_at, updated_at
			) VALUES ('bl', $1, 'root-1', 'eff-live', 'tokens', $2, 10, 'reserved', $3, $3)`,
			tc.user, tc.sid, now); err != nil {
			t.Fatal(err)
		}
	}
	if err := stores.ArtifactMeta.Create(ctx, &artifact.Meta{
		ID: artID, SessionID: sidMove, Name: "note.txt", MimeType: "text/plain", Size: 4, SHA256: strings.Repeat("c", 64), CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := stores.ArtifactMeta.Create(ctx, &artifact.Meta{
		ID: artDelID, SessionID: sidMove, Name: "tmp.txt", MimeType: "text/plain", Size: 2, SHA256: strings.Repeat("d", 64), CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	// 在目标分片预置已在源库删除的残留行，验证删除同步防复活。
	if _, err := p1.Exec(ctx, `
		INSERT INTO effects (
			session_id, effect_id, exec_id, adapter_id, capability_id, capability_version,
			idempotency_mode, idempotency_window_seconds, reconcile_mode, cancel_mode,
			dispatch_stage, outcome_knowledge, cancel_disposition, params_sha256, projection_sha256,
			approval_proof_id, approval_consumed, delivery_no, dispatch_epoch, recipient, resource,
			compensation_of, reconcile_until, reconcile_claim, last_retry_claim, accepts_late_evidence,
			updated_at, created_at
		) VALUES (
			$1, 'eff-stale', 'exec-stale', 'adp', 'cap', 'v1',
			1, 60, 1, 0,
			'dispatch_started', 'unknown', 'none', repeat('a', 64), repeat('b', 64),
			'', false, 1, 1, 'rcpt', 'res',
			'', $2, 0, 0, false,
			$3, $3
		)`, sidMove, now.Add(time.Hour), now); err != nil {
		t.Fatal(err)
	}
	if _, err := p1.Exec(ctx, `
		INSERT INTO effect_receipts (
			session_id, effect_id, receiver_receipt_id, dispatch_epoch,
			outcome_knowledge, cancel_disposition, evidence_ref, created_at
		) VALUES ($1, 'eff-stale', 'rcpt-stale', 1, 'unknown', 'none', 'ev-stale', $2)`,
		sidMove, now); err != nil {
		t.Fatal(err)
	}
	if _, err := p1.Exec(ctx, `
		INSERT INTO execution_budgets (
			business_line, end_user, root_exec_id, root_session_id,
			limits_json, consumed_json, reserved_json, created_at, updated_at
		) VALUES ('bl', $1, 'root-stale', $2, '{}', '{}', '{}', $3, $3)`,
		userMove, sidMove, now); err != nil {
		t.Fatal(err)
	}
	if _, err := p1.Exec(ctx, `
		INSERT INTO budget_reservations (
			business_line, end_user, root_exec_id, effect_id, dimension, session_id,
			reserved_amount, state, created_at, updated_at
		) VALUES ('bl', $1, 'root-stale', 'eff-stale', 'tokens', $2, 5, 'reserved', $3, $3)`,
		userMove, sidMove, now); err != nil {
		t.Fatal(err)
	}

	// 推进源库序列，校验目标库序列同步。
	if _, err := p0.Exec(ctx, `SELECT setval('work_seq', 500, true), setval('inbox_seq', 700, true)`); err != nil {
		t.Fatal(err)
	}

	if err := pg.SetSlotFences(ctx, p1, moveSlots, shard.SlotFenced, 0); err != nil {
		t.Fatal(err)
	}
	rep, err := reshard.MoveSlots(ctx, p0, p1, moveSlots, reshard.Options{
		TargetShard: 1, DrainTimeout: 2 * time.Second, PurgeSource: true,
	})
	if err != nil {
		t.Fatalf("MoveSlots failed: %v", err)
	}
	if !rep.EventsMatch || rep.SessionsSeen != 1 {
		t.Fatalf("unexpected report: %+v", rep)
	}
	if rep.DeletedRows["effect_receipts"] != 1 || rep.DeletedRows["effects"] != 1 ||
		rep.DeletedRows["budget_reservations"] != 1 || rep.DeletedRows["execution_budgets"] != 1 {
		t.Fatalf("unexpected DeletedRows: %+v", rep.DeletedRows)
	}

	// 校验序列推进与 PurgeSource 结果。
	var dstWorkSeq, dstInboxSeq int64
	if err := p1.QueryRow(ctx, `SELECT (SELECT last_value FROM work_seq), (SELECT last_value FROM inbox_seq)`).Scan(&dstWorkSeq, &dstInboxSeq); err != nil {
		t.Fatal(err)
	}
	if dstWorkSeq < 500 || dstInboxSeq < 700 {
		t.Fatalf("dst sequences (%d, %d) < src (500, 700)", dstWorkSeq, dstInboxSeq)
	}
	for _, tc := range []struct {
		query string
		want  int
	}{
		{`SELECT count(*) FROM events WHERE session_id = '` + sidMove + `'`, 0},
		{`SELECT count(*) FROM effects WHERE session_id = '` + sidMove + `'`, 0},
		{`SELECT count(*) FROM effect_receipts WHERE session_id = '` + sidMove + `'`, 0},
		{`SELECT count(*) FROM execution_budgets WHERE end_user = '` + userMove + `'`, 0},
		{`SELECT count(*) FROM budget_reservations WHERE end_user = '` + userMove + `'`, 0},
		{`SELECT count(*) FROM events WHERE session_id = '` + sidKeep + `'`, 1},
		{`SELECT count(*) FROM effects WHERE session_id = '` + sidKeep + `'`, 1},
		{`SELECT count(*) FROM effect_receipts WHERE session_id = '` + sidKeep + `'`, 1},
		{`SELECT count(*) FROM execution_budgets WHERE end_user = '` + userKeep + `'`, 1},
		{`SELECT count(*) FROM budget_reservations WHERE end_user = '` + userKeep + `'`, 1},
	} {
		var got int
		if err := p0.QueryRow(ctx, tc.query).Scan(&got); err != nil || got != tc.want {
			t.Fatalf("src %s = %d (err %v), want %d", tc.query, got, err, tc.want)
		}
	}
	for _, tc := range []struct {
		query string
		want  int
	}{
		{`SELECT count(*) FROM effect_receipts WHERE session_id = '` + sidMove + `' AND effect_id = 'eff-live'`, 1},
		{`SELECT count(*) FROM budget_reservations WHERE end_user = '` + userMove + `' AND root_exec_id = 'root-1'`, 1},
		{`SELECT count(*) FROM effects WHERE session_id = '` + sidMove + `' AND effect_id = 'eff-stale'`, 0},
		{`SELECT count(*) FROM effect_receipts WHERE session_id = '` + sidMove + `' AND effect_id = 'eff-stale'`, 0},
		{`SELECT count(*) FROM execution_budgets WHERE end_user = '` + userMove + `' AND root_exec_id = 'root-stale'`, 0},
		{`SELECT count(*) FROM budget_reservations WHERE end_user = '` + userMove + `' AND root_exec_id = 'root-stale'`, 0},
	} {
		var got int
		if err := p1.QueryRow(ctx, tc.query).Scan(&got); err != nil || got != tc.want {
			t.Fatalf("dst %s = %d (err %v), want %d", tc.query, got, err, tc.want)
		}
	}

	// 校验源库 DB 级围栏已落盘并拒绝直接写入。
	fences, err := pg.ListSlotFences(ctx, p0)
	if err != nil || fences[slotMove] != shard.SlotFenced {
		t.Fatalf("expected slot %d fenced on source: %v, %v", slotMove, fences, err)
	}
	if _, err := parts[0].Log.Append(ctx, lifecycle.SessionOnly(sidMove), 0, nil, &v2.Event{
		Id:      "ev-fenced",
		Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "e0", InputId: "i0"}},
	}); !shard.IsFenced(err) {
		t.Fatalf("source Log.Append on fenced slot = %v, want ErrSlotFenced", err)
	}
	if err := parts[0].Queue.Enqueue(ctx, sidMove, workqueue.Class{BusinessLine: "bl", Priority: workqueue.Interactive}); !shard.IsFenced(err) {
		t.Fatalf("source Queue.Enqueue on fenced slot = %v, want ErrSlotFenced", err)
	}

	// 热切路由表到分片 1（验证 PostgresShard 内部定位器跟随 SwapLocator 实时更新）。
	locV2, err := shard.ParseDeployment([]byte(`{
		"version": "v2",
		"table": {"shards": [0, 1], "ranges": [
			{"first": 0, "last": 127, "shard": 1},
			{"first": 128, "last": 511, "shard": 0},
			{"first": 512, "last": 1023, "shard": 1}
		]}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := stores.SwapLocator(locV2); err != nil {
		t.Fatal(err)
	}

	// 验证热切后 Index.LookupSession 与全部 6 个 ArtifactMeta 方法及 Stat 均无 "does not own target"。
	gotSes, err := stores.Index.LookupSession(ctx, sidMove)
	if err != nil || gotSes.ID != sidMove || gotSes.EndUser != userMove {
		t.Fatalf("post-cutover Index.LookupSession = %+v, %v", gotSes, err)
	}
	gotMeta, err := stores.ArtifactMeta.Get(ctx, sidMove, artID)
	if err != nil || gotMeta.ID != artID {
		t.Fatalf("post-cutover ArtifactMeta.Get = %+v, %v", gotMeta, err)
	}
	if _, err := artSvc.Stat(ctx, sidMove, artID); err != nil {
		t.Fatalf("post-cutover artifact.Service.Stat failed: %v", err)
	}
	if m, err := stores.ArtifactMeta.Lookup(ctx, artID); err != nil || m.SessionID != sidMove {
		t.Fatalf("post-cutover ArtifactMeta.Lookup = %+v, %v", m, err)
	}
	if list, err := stores.ArtifactMeta.List(ctx, sidMove); err != nil || len(list) != 2 {
		t.Fatalf("post-cutover ArtifactMeta.List = %d, %v", len(list), err)
	}
	artPostID, err := ids.WithSession("art", "post", sidMove)
	if err != nil {
		t.Fatal(err)
	}
	if err := stores.ArtifactMeta.Create(ctx, &artifact.Meta{
		ID: artPostID, SessionID: sidMove, Name: "post.txt", MimeType: "text/plain", Size: 1, SHA256: strings.Repeat("e", 64), CreatedAt: now,
	}); err != nil {
		t.Fatalf("post-cutover ArtifactMeta.Create failed: %v", err)
	}
	if err := stores.ArtifactMeta.Delete(ctx, sidMove, artDelID); err != nil {
		t.Fatalf("post-cutover ArtifactMeta.Delete failed: %v", err)
	}
	if err := stores.ArtifactMeta.BlockSession(ctx, sidMove, now.Add(time.Minute)); err != nil {
		t.Fatalf("post-cutover ArtifactMeta.BlockSession failed: %v", err)
	}
	if _, err := artSvc.Stat(ctx, sidMove, artID); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatalf("post-cutover Stat after BlockSession = %v, want ErrNotFound", err)
	}

	// 热切后继续向目标分片追加事件，应无丢失且序号连续。
	if _, err := stores.Log.Append(ctx, lifecycle.SessionOnly(sidMove), 1, nil, &v2.Event{
		Id:      "ev2",
		Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "e1", InputId: "i1"}},
	}); err != nil {
		t.Fatalf("post-cutover Append failed: %v", err)
	}
	evs, err := stores.Log.Read(ctx, sidMove, 0, 0)
	if err != nil || len(evs) != 2 {
		t.Fatalf("expected 2 events after cutover, got %d, %v", len(evs), err)
	}
	var dstEvents int
	if err := p1.QueryRow(ctx, `SELECT count(*) FROM events WHERE session_id = $1`, sidMove).Scan(&dstEvents); err != nil || dstEvents != 2 {
		t.Fatalf("expected 2 events on shard 1, got %d, %v", dstEvents, err)
	}
}

func TestOnlineSlotMigrationSandboxDrainAndFence(t *testing.T) {
	ctx := t.Context()
	p0, _ := pgtest.Fresh(t)
	p1, _ := pgtest.Fresh(t)
	_, sid, slot := pickReshardPair(t, func(s int) bool { return s < 128 })

	if _, err := p0.Exec(ctx, `
		INSERT INTO sandbox_items (session_id, leased, holder, token, lease_expires, ord, business_line, priority, ready_at)
		VALUES ($1, true, 'h1', 1, now() + interval '1 minute', 1, 'bl', 2, now())`, "sbx_"+sid); err != nil {
		t.Fatal(err)
	}
	if err := pg.SetSlotFences(ctx, p1, []int{slot}, shard.SlotFenced, 0); err != nil {
		t.Fatal(err)
	}
	_, err := reshard.MoveSlots(ctx, p0, p1, []int{slot}, reshard.Options{
		TargetShard: 1, DrainTimeout: 120 * time.Millisecond, PollInterval: 20 * time.Millisecond,
	})
	if err == nil || !strings.Contains(err.Error(), "active lease") {
		t.Fatalf("expected active sandbox lease drain timeout, got %v", err)
	}
	if _, err := p0.Exec(ctx, `UPDATE sandbox_items SET leased = false WHERE session_id = $1`, "sbx_"+sid); err != nil {
		t.Fatal(err)
	}
	if _, err := reshard.MoveSlots(ctx, p0, p1, []int{slot}, reshard.Options{
		TargetShard: 1, DrainTimeout: 500 * time.Millisecond, PollInterval: 20 * time.Millisecond,
	}); err != nil {
		t.Fatalf("MoveSlots after sandbox release failed: %v", err)
	}
	fences, err := pg.ListSlotFences(ctx, p0)
	if err != nil || fences[slot] != shard.SlotFenced {
		t.Fatalf("expected slot %d fenced after sandbox drain: %v, %v", slot, fences, err)
	}
}
