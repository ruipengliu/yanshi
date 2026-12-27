package reshard_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/pg/reshard"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func pickUserAndSession(t *testing.T, wantSlot func(int) bool) (user, sid string, slot int) {
	t.Helper()
	for i := range 20000 {
		cand := fmt.Sprintf("u_%d", i)
		if wantSlot(shard.Hash(cand)) {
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
		if wantSlot(s) {
			return user, cand, s
		}
	}
	t.Fatal("failed to pick matching session")
	return "", "", 0
}

func TestMoveSlotsFKOrderDeleteSyncSequenceEpochAndPurge(t *testing.T) {
	ctx := t.Context()
	src, nSrc := pgtest.Fresh(t)
	dst, _ := pgtest.Fresh(t)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	userMove, sidMove, slotMove := pickUserAndSession(t, func(s int) bool { return s < 128 })
	userKeep, sidKeep, _ := pickUserAndSession(t, func(s int) bool { return s >= 512 })
	// 若用户与会话落在不同槽位，显式迁出二者槽位。
	moveSlots := []int{slotMove}
	if uSlot := shard.Hash(userMove); uSlot != slotMove {
		moveSlots = append(moveSlots, uSlot)
	}

	// 写入父子外键表（effects -> effect_receipts，execution_budgets -> budget_reservations）、
	// 带生成主键列表（interactions）及 numeric(20,0) 主键表（model_streams）。
	srcLog := pglog.New(src, nSrc)
	for _, tc := range []struct {
		user string
		sid  string
	}{
		{userMove, sidMove},
		{userKeep, sidKeep},
	} {
		if _, err := srcLog.Append(ctx, lifecycle.SessionOnly(tc.sid), 0, nil, &v2.Event{
			Id:      "ev1",
			Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "bl", EndUser: tc.user}},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := src.Exec(ctx, `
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
		if _, err := src.Exec(ctx, `
			INSERT INTO effect_receipts (
				session_id, effect_id, receiver_receipt_id, dispatch_epoch,
				outcome_knowledge, cancel_disposition, evidence_ref, created_at
			) VALUES ($1, 'eff-live', 'rcpt-live', 1, 'unknown', 'none', 'ev-ref', $2)`,
			tc.sid, now); err != nil {
			t.Fatal(err)
		}
		if _, err := src.Exec(ctx, `
			INSERT INTO execution_budgets (
				business_line, end_user, root_exec_id, root_session_id,
				limits_json, consumed_json, reserved_json, created_at, updated_at
			) VALUES ('bl', $1, 'root-1', $2, '{}', '{}', '{}', $3, $3)`,
			tc.user, tc.sid, now); err != nil {
			t.Fatal(err)
		}
		if _, err := src.Exec(ctx, `
			INSERT INTO budget_reservations (
				business_line, end_user, root_exec_id, effect_id, dimension, session_id,
				reserved_amount, state, created_at, updated_at
			) VALUES ('bl', $1, 'root-1', 'eff-live', 'tokens', $2, 10, 'reserved', $3, $3)`,
			tc.user, tc.sid, now); err != nil {
			t.Fatal(err)
		}
		if _, err := src.Exec(ctx, `
			INSERT INTO interactions (
				session_id, interaction_id, exec_id, kind, version, responder_scope,
				source_exec_id, opened_seq
			) VALUES ($1, '\x696e7431', '\x657831', '\x61', 1, ARRAY['\x75'::bytea], '\x7231', 1)`,
			tc.sid); err != nil {
			t.Fatal(err)
		}
		if _, err := src.Exec(ctx, `
			INSERT INTO model_streams (
				session_id, stream_key, exec_id, exec_epoch, generation, stream_kind,
				owner, owner_epoch, lease_until, cancel_id, cancel_reason, status, terminal_evidence
			) VALUES ($1, 'sk-live', 'exec-1', 1, 1, 'model', 'owner', 1, $2, '', '', 'ended', 'owner_closed')`,
			tc.sid, now.Add(-time.Minute)); err != nil {
			t.Fatal(err)
		}
	}

	// 在目标库预置“预拷贝后已在源库删除”的残留记录（含外键父子表、generated PK 与 numeric PK 表），验证防复活删除。
	if _, err := dst.Exec(ctx, `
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
	if _, err := dst.Exec(ctx, `
		INSERT INTO effect_receipts (
			session_id, effect_id, receiver_receipt_id, dispatch_epoch,
			outcome_knowledge, cancel_disposition, evidence_ref, created_at
		) VALUES ($1, 'eff-stale', 'rcpt-stale', 1, 'unknown', 'none', 'ev-stale', $2)`,
		sidMove, now); err != nil {
		t.Fatal(err)
	}
	if _, err := dst.Exec(ctx, `
		INSERT INTO execution_budgets (
			business_line, end_user, root_exec_id, root_session_id,
			limits_json, consumed_json, reserved_json, created_at, updated_at
		) VALUES ('bl', $1, 'root-stale', $2, '{}', '{}', '{}', $3, $3)`,
		userMove, sidMove, now); err != nil {
		t.Fatal(err)
	}
	if _, err := dst.Exec(ctx, `
		INSERT INTO budget_reservations (
			business_line, end_user, root_exec_id, effect_id, dimension, session_id,
			reserved_amount, state, created_at, updated_at
		) VALUES ('bl', $1, 'root-stale', 'eff-stale', 'tokens', $2, 5, 'reserved', $3, $3)`,
		userMove, sidMove, now); err != nil {
		t.Fatal(err)
	}
	if _, err := dst.Exec(ctx, `
		INSERT INTO interactions (
			session_id, interaction_id, exec_id, kind, version, responder_scope,
			source_exec_id, opened_seq
		) VALUES ($1, '\x7374616c65', '\x657831', '\x61', 1, ARRAY['\x75'::bytea], '\x7231', 1)`,
		sidMove); err != nil {
		t.Fatal(err)
	}
	if _, err := dst.Exec(ctx, `
		INSERT INTO model_streams (
			session_id, stream_key, exec_id, exec_epoch, generation, stream_kind,
			owner, owner_epoch, lease_until, cancel_id, cancel_reason, status, terminal_evidence
		) VALUES ($1, 'sk-stale', 'exec-1', 1, 2, 'model', 'owner', 1, $2, '', '', 'ended', 'owner_closed')`,
		sidMove, now.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}

	// 推进源库序列，并记录目标库初始 outbox_stream 世代。
	if _, err := src.Exec(ctx, `SELECT setval('work_seq', 500, true), setval('inbox_seq', 700, true)`); err != nil {
		t.Fatal(err)
	}
	var srcWorkSeq, srcInboxSeq int64
	if err := src.QueryRow(ctx, `SELECT (SELECT last_value FROM work_seq), (SELECT last_value FROM inbox_seq)`).Scan(&srcWorkSeq, &srcInboxSeq); err != nil {
		t.Fatal(err)
	}
	var oldEpoch string
	if err := dst.QueryRow(ctx, `SELECT stream_epoch FROM outbox_stream WHERE singleton`).Scan(&oldEpoch); err != nil {
		t.Fatal(err)
	}

	if err := pg.SetSlotFences(ctx, dst, moveSlots, shard.SlotFenced, 0); err != nil {
		t.Fatal(err)
	}
	rep, err := reshard.MoveSlots(ctx, src, dst, moveSlots, reshard.Options{
		TargetShard:  1,
		DrainTimeout: 2 * time.Second,
		PurgeSource:  true,
	})
	if err != nil {
		t.Fatalf("MoveSlots failed: %v", err)
	}
	if !rep.EventsMatch || rep.SessionsSeen != 1 {
		t.Fatalf("unexpected report: %+v", rep)
	}

	// 1. 验证目标库收到父子外键行且残留删除行已被清除。
	for _, tc := range []struct {
		query string
		want  int
	}{
		{`SELECT count(*) FROM effects WHERE session_id = '` + sidMove + `' AND effect_id = 'eff-live'`, 1},
		{`SELECT count(*) FROM effect_receipts WHERE session_id = '` + sidMove + `' AND effect_id = 'eff-live'`, 1},
		{`SELECT count(*) FROM execution_budgets WHERE end_user = '` + userMove + `' AND root_exec_id = 'root-1'`, 1},
		{`SELECT count(*) FROM budget_reservations WHERE end_user = '` + userMove + `' AND root_exec_id = 'root-1'`, 1},
		{`SELECT count(*) FROM effects WHERE session_id = '` + sidMove + `' AND effect_id = 'eff-stale'`, 0},
		{`SELECT count(*) FROM effect_receipts WHERE session_id = '` + sidMove + `' AND effect_id = 'eff-stale'`, 0},
		{`SELECT count(*) FROM execution_budgets WHERE end_user = '` + userMove + `' AND root_exec_id = 'root-stale'`, 0},
		{`SELECT count(*) FROM budget_reservations WHERE end_user = '` + userMove + `' AND root_exec_id = 'root-stale'`, 0},
		{`SELECT count(*) FROM interactions WHERE session_id = '` + sidMove + `'`, 1},
		{`SELECT count(*) FROM model_streams WHERE session_id = '` + sidMove + `'`, 1},
		{`SELECT count(*) FROM model_streams WHERE session_id = '` + sidMove + `' AND stream_key = 'sk-stale'`, 0},
	} {
		var got int
		if err := dst.QueryRow(ctx, tc.query).Scan(&got); err != nil || got != tc.want {
			t.Fatalf("dst %s = %d (err %v), want %d", tc.query, got, err, tc.want)
		}
	}
	if rep.DeletedRows["effect_receipts"] != 1 || rep.DeletedRows["effects"] != 1 ||
		rep.DeletedRows["budget_reservations"] != 1 || rep.DeletedRows["execution_budgets"] != 1 ||
		rep.DeletedRows["interactions"] != 1 || rep.DeletedRows["model_streams"] != 1 {
		t.Fatalf("unexpected DeletedRows: %+v", rep.DeletedRows)
	}

	// 2. 验证序列推进与 outbox_stream 世代轮换。
	var dstWorkSeq, dstInboxSeq int64
	if err := dst.QueryRow(ctx, `SELECT (SELECT last_value FROM work_seq), (SELECT last_value FROM inbox_seq)`).Scan(&dstWorkSeq, &dstInboxSeq); err != nil {
		t.Fatal(err)
	}
	if dstWorkSeq < srcWorkSeq || dstInboxSeq < srcInboxSeq {
		t.Fatalf("dst sequences (%d, %d) < src (%d, %d)", dstWorkSeq, dstInboxSeq, srcWorkSeq, srcInboxSeq)
	}
	var newEpoch string
	if err := dst.QueryRow(ctx, `SELECT stream_epoch FROM outbox_stream WHERE singleton`).Scan(&newEpoch); err != nil {
		t.Fatal(err)
	}
	if newEpoch == oldEpoch {
		t.Fatalf("dst outbox_stream epoch did not rotate: %s", newEpoch)
	}

	// 3. 验证 PurgeSource 已清理迁出槽位并保留未迁出槽位，且源围栏保持 fenced。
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
		if err := src.QueryRow(ctx, tc.query).Scan(&got); err != nil || got != tc.want {
			t.Fatalf("src %s = %d (err %v), want %d", tc.query, got, err, tc.want)
		}
	}
	fences, err := pg.ListSlotFences(ctx, src)
	if err != nil || fences[slotMove] != shard.SlotFenced {
		t.Fatalf("expected source slot %d fenced, got %v err=%v", slotMove, fences, err)
	}
}

func TestMoveSlotsDrainsSandboxAndModelStreamLeases(t *testing.T) {
	ctx := t.Context()
	t.Run("sandbox_items", func(t *testing.T) {
		src, _ := pgtest.Fresh(t)
		dst, _ := pgtest.Fresh(t)
		_, sid, slot := pickUserAndSession(t, func(s int) bool { return s < 128 })
		if _, err := src.Exec(ctx, `
			INSERT INTO sandbox_items (session_id, leased, holder, token, lease_expires, ord, business_line, priority, ready_at)
			VALUES ($1, true, 'h1', 1, now() + interval '1 minute', 1, 'bl', 2, now())`, "sbx_"+sid); err != nil {
			t.Fatal(err)
		}
		if err := pg.SetSlotFences(ctx, dst, []int{slot}, shard.SlotFenced, 0); err != nil {
			t.Fatal(err)
		}
		_, err := reshard.MoveSlots(ctx, src, dst, []int{slot}, reshard.Options{
			TargetShard: 1, DrainTimeout: 120 * time.Millisecond, PollInterval: 20 * time.Millisecond,
		})
		if err == nil || !strings.Contains(err.Error(), "active lease") {
			t.Fatalf("expected active sandbox lease drain timeout, got %v", err)
		}
		if _, err := src.Exec(ctx, `UPDATE sandbox_items SET leased = false WHERE session_id = $1`, "sbx_"+sid); err != nil {
			t.Fatal(err)
		}
		if _, err := reshard.MoveSlots(ctx, src, dst, []int{slot}, reshard.Options{
			TargetShard: 1, DrainTimeout: 500 * time.Millisecond, PollInterval: 20 * time.Millisecond,
		}); err != nil {
			t.Fatalf("MoveSlots after sandbox release failed: %v", err)
		}
	})
	t.Run("model_streams", func(t *testing.T) {
		src, _ := pgtest.Fresh(t)
		dst, _ := pgtest.Fresh(t)
		_, sid, slot := pickUserAndSession(t, func(s int) bool { return s < 128 })
		if _, err := src.Exec(ctx, `
			INSERT INTO model_streams (
				session_id, stream_key, exec_id, exec_epoch, generation, stream_kind,
				owner, owner_epoch, lease_until, cancel_id, cancel_reason, status, terminal_evidence
			) VALUES ($1, 'sk', 'exec-1', 1, 1, 'model', 'owner', 1, now() + interval '1 minute', '', '', 'active', '')`, sid); err != nil {
			t.Fatal(err)
		}
		if err := pg.SetSlotFences(ctx, dst, []int{slot}, shard.SlotFenced, 0); err != nil {
			t.Fatal(err)
		}
		_, err := reshard.MoveSlots(ctx, src, dst, []int{slot}, reshard.Options{
			TargetShard: 1, DrainTimeout: 120 * time.Millisecond, PollInterval: 20 * time.Millisecond,
		})
		if err == nil || !strings.Contains(err.Error(), "active lease") {
			t.Fatalf("expected active model_stream lease drain timeout, got %v", err)
		}
		if _, err := src.Exec(ctx, `UPDATE model_streams SET status = 'ended', terminal_evidence = 'owner_closed' WHERE session_id = $1`, sid); err != nil {
			t.Fatal(err)
		}
		if _, err := reshard.MoveSlots(ctx, src, dst, []int{slot}, reshard.Options{
			TargetShard: 1, DrainTimeout: 500 * time.Millisecond, PollInterval: 20 * time.Millisecond,
		}); err != nil {
			t.Fatalf("MoveSlots after model_stream ended failed: %v", err)
		}
	})
}

func TestDBEnforcedSlotFences(t *testing.T) {
	ctx := t.Context()
	pool, n := pgtest.Fresh(t)
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	logStore := pglog.New(pool, n)
	q := pgqueue.New(pool, clk, pgqueue.Sessions).WithNotifier(n)
	sbxQ := pgqueue.New(pool, clk, pgqueue.Sandboxes).WithNotifier(n)
	waking := logStore.Waking(q)

	user, fencedSID, fencedSlot := pickUserAndSession(t, func(s int) bool { return s < 128 })
	_, openSID, _ := pickUserAndSession(t, func(s int) bool { return s >= 512 })

	// 在围栏槽位预置超过 64 条可认领记录（模拟 LIMIT 64 饿死边界），以及 1 条未围栏记录。
	for i := range 70 {
		id := fmt.Sprintf("ses_v1_%s_%s_f%d",
			strings.Split(fencedSID, "_")[2], strings.Split(fencedSID, "_")[3], i)
		if err := q.Enqueue(ctx, id, workqueue.Class{BusinessLine: "bl", Priority: workqueue.Interactive}); err != nil {
			t.Fatal(err)
		}
	}
	if err := q.Enqueue(ctx, openSID, workqueue.Class{BusinessLine: "bl", Priority: workqueue.Background}); err != nil {
		t.Fatal(err)
	}
	// 在 work_dues 放置一条围栏槽位的远期停放记录。
	if _, err := pool.Exec(ctx, `
		INSERT INTO work_dues (session_id, business_line, priority, ord, due_at)
		VALUES ($1, 'bl', 2, nextval('work_seq'), $2)`, fencedSID, clk.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}

	if err := pg.SetSlotFences(ctx, pool, []int{fencedSlot}, shard.SlotFenced, 1); err != nil {
		t.Fatal(err)
	}

	ev := &v2.Event{
		Id:      "ev1",
		Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "bl", EndUser: user}},
	}
	if _, err := logStore.Append(ctx, lifecycle.SessionOnly(fencedSID), 0, nil, ev); !shard.IsFenced(err) || !pg.IsUnavailable(err) {
		t.Fatalf("pglog.Append on fenced slot = %v, want ErrSlotFenced", err)
	}
	if _, err := waking.AppendAndEnqueue(ctx, lifecycle.SessionOnly(fencedSID), 0, workqueue.Wake{Class: workqueue.Class{BusinessLine: "bl", Priority: workqueue.Interactive}}, nil, ev); !shard.IsFenced(err) || !pg.IsUnavailable(err) {
		t.Fatalf("AppendAndEnqueue on fenced slot = %v, want ErrSlotFenced", err)
	}
	if err := q.Enqueue(ctx, fencedSID, workqueue.Class{BusinessLine: "bl", Priority: workqueue.Interactive}); !shard.IsFenced(err) || !pg.IsUnavailable(err) {
		t.Fatalf("pgqueue.Enqueue on fenced slot = %v, want ErrSlotFenced", err)
	}
	if err := sbxQ.Enqueue(ctx, "sbx_"+fencedSID, workqueue.Class{BusinessLine: "bl", Priority: workqueue.Interactive}); !shard.IsFenced(err) || !pg.IsUnavailable(err) {
		t.Fatalf("sandbox Enqueue on fenced slot = %v, want ErrSlotFenced", err)
	}
	// work_dues 中的围栏记录不得被 JoinOrBeginEnqueue 搬移到 work_items。
	var dueCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM work_dues WHERE session_id = $1`, fencedSID).Scan(&dueCount); err != nil || dueCount != 1 {
		t.Fatalf("fenced work_dues row was moved (count=%d err=%v)", dueCount, err)
	}
	// 定向认领围栏会话必须返回 ErrSlotFenced。
	if _, err := q.Claim(ctx, "w1", time.Minute, workqueue.Pool{SessionID: fencedSID}); !shard.IsFenced(err) || !pg.IsUnavailable(err) {
		t.Fatalf("targeted Claim on fenced slot = %v, want ErrSlotFenced", err)
	}
	// 通用认领必须跳过前 70 条高优先级围栏行并认领未围栏的 openSID（无饿死）。
	lease, err := q.Claim(ctx, "w1", time.Minute, workqueue.Pool{})
	if err != nil || lease.SessionID != openSID {
		t.Fatalf("Claim = %+v err=%v, want %s", lease, err, openSID)
	}
	// 非版本化 ID 在 Append / Enqueue 中跳过围栏校验，保持兼容。
	if err := q.Enqueue(ctx, "plain-session-id", workqueue.Class{BusinessLine: "bl", Priority: workqueue.Interactive}); err != nil {
		t.Fatalf("unversioned Enqueue failed: %v", err)
	}
}

func TestReconcileDeletesSingleConnOver256Rows(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	src, _ := pgtest.Fresh(t)
	dst, _ := pgtest.Fresh(t)
	_, sid, slot := pickUserAndSession(t, func(s int) bool { return s < 128 })

	// 预置 300 条超过单批 256 行的目标库残留事件，确保删除同步在 MaxConns=1 连接池下不自死锁。
	if _, err := dst.Exec(ctx, `
		INSERT INTO events (session_id, seq, data, schema_version)
		SELECT $1, i, '\x01'::bytea, 2 FROM generate_series(1, 300) i`, sid); err != nil {
		t.Fatal(err)
	}
	cfg := dst.Config().Copy()
	cfg.MaxConns = 1
	singleDst, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer singleDst.Close()

	if err := pg.SetSlotFences(ctx, singleDst, []int{slot}, shard.SlotFenced, 0); err != nil {
		t.Fatal(err)
	}
	rep, err := reshard.MoveSlots(ctx, src, singleDst, []int{slot}, reshard.Options{
		TargetShard:  1,
		DrainTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("MoveSlots with MaxConns=1 dst failed: %v", err)
	}
	if rep.DeletedRows["events"] != 300 {
		t.Fatalf("expected 300 deleted events, got %+v", rep.DeletedRows)
	}
	var remaining int
	if err := singleDst.QueryRow(ctx, `SELECT count(*) FROM events WHERE session_id = $1`, sid).Scan(&remaining); err != nil || remaining != 0 {
		t.Fatalf("expected 0 remaining events on dst, got %d (err %v)", remaining, err)
	}
}
