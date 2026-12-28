package reshard_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/pg/reshard"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func TestMoveSlotsOnlinePreCopyDeltaAndAbort(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	src, ns := pgtest.FreshDatabase(t)
	dst, nd := pgtest.FreshDatabase(t)

	user, sid1, slot := pickUserAndSession(t, func(s int) bool { return s < 128 })
	// 再找两个同槽位会话：一个用于 Pre-Copy 后被删除，一个在 Pre-Copy 后新建。
	var sidDeleted, sidNew string
	for i := 0; i < 20000 && (sidDeleted == "" || sidNew == ""); i++ {
		_, cand, _ := pickUserAndSession(t, func(candSlot int) bool { return candSlot == slot })
		if cand == sid1 {
			continue
		}
		if sidDeleted == "" {
			sidDeleted = cand
		} else if cand != sidDeleted {
			sidNew = cand
		}
	}
	slots := []int{slot}
	if uSlot := shard.Hash(user); uSlot != slot {
		slots = append(slots, uSlot)
	}
	mustSucceed(t, pg.SetSlotFences(ctx, dst, slots, shard.SlotFenced, 0))

	srcLog, dstLog := pglog.New(src, ns), pglog.New(dst, nd)
	// Pre-Copy 前写入历史事件：sid1 写入 20 条，sidDeleted 写入 3 条。
	_, err := srcLog.Append(ctx, lifecycle.SessionOnly(sid1), 0, nil, &v2.Event{
		Id:      "s1-1",
		Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "demo", EndUser: user}},
	})
	mustSucceed(t, err)
	for seq := uint64(2); seq <= 20; seq++ {
		_, err = srcLog.Append(ctx, lifecycle.SessionOnly(sid1), seq-1, nil, &v2.Event{
			Id:      fmt.Sprintf("s1-%d", seq),
			Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: fmt.Sprintf("e-%d", seq), InputId: fmt.Sprintf("i-%d", seq)}},
		})
		mustSucceed(t, err)
	}
	_, err = srcLog.Append(ctx, lifecycle.SessionOnly(sidDeleted), 0, nil, &v2.Event{
		Id:      "del-1",
		Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "demo", EndUser: user}},
	})
	mustSucceed(t, err)
	for seq := uint64(2); seq <= 3; seq++ {
		_, err = srcLog.Append(ctx, lifecycle.SessionOnly(sidDeleted), seq-1, nil, &v2.Event{
			Id:      fmt.Sprintf("del-%d", seq),
			Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: fmt.Sprintf("de-%d", seq), InputId: fmt.Sprintf("di-%d", seq)}},
		})
		mustSucceed(t, err)
	}

	var afterPreCopyRan bool
	rep, err := reshard.MoveSlots(ctx, src, dst, slots, reshard.Options{
		TargetShard:  1,
		RequireEmpty: true,
		PreCopy:      true,
		DrainTimeout: 5 * time.Second,
		AfterPreCopy: func(hookCtx context.Context) error {
			afterPreCopyRan = true
			// Pre-Copy 完成后目标槽位仍必须处于 fenced，不可写入。
			if _, werr := dstLog.Append(hookCtx, lifecycle.SessionOnly(sidNew), 0, nil, &v2.Event{
				Id:      "dst-blocked",
				Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "demo", EndUser: user}},
			}); !pg.IsUnavailable(werr) {
				return fmt.Errorf("destination accepted write during precopy fenced state: %w", werr)
			}
			// 源库在 Pre-Copy 期间与之后保持 active，可无阻塞继续写入增量、新建会话与删除会话。
			for seq := uint64(21); seq <= 23; seq++ {
				if _, werr := srcLog.Append(hookCtx, lifecycle.SessionOnly(sid1), seq-1, nil, &v2.Event{
					Id:      fmt.Sprintf("s1-%d", seq),
					Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: fmt.Sprintf("e-%d", seq), InputId: fmt.Sprintf("i-%d", seq)}},
				}); werr != nil {
					return fmt.Errorf("append delta to sid1: %w", werr)
				}
			}
			if _, werr := srcLog.Append(hookCtx, lifecycle.SessionOnly(sidNew), 0, nil, &v2.Event{
				Id:      "new-1",
				Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "demo", EndUser: user}},
			}); werr != nil {
				return fmt.Errorf("create sidNew after precopy: %w", werr)
			}
			if _, werr := src.Exec(hookCtx, "DELETE FROM events WHERE session_id=$1", sidDeleted); werr != nil {
				return fmt.Errorf("delete sidDeleted after precopy: %w", werr)
			}
			return nil
		},
	})
	mustSucceed(t, err)
	if !afterPreCopyRan {
		t.Fatal("expected AfterPreCopy hook to run")
	}
	if !rep.EventsMatch || rep.Generation != 1 || rep.SessionsSeen != 2 {
		t.Fatalf("unexpected report: %+v", rep)
	}
	// PreCopyRows 应为 23（20+3），DeltaRows 应仅传输增量 4 行（sid1 的 3 条 + sidNew 的 1 条），DeletedRows 应清除 sidDeleted 的 3 条。
	if rep.PreCopyRows["events"] != 23 {
		t.Fatalf("PreCopyRows[events] = %d, want 23", rep.PreCopyRows["events"])
	}
	if rep.DeltaRows["events"] != 4 {
		t.Fatalf("DeltaRows[events] = %d, want 4 (delta only)", rep.DeltaRows["events"])
	}
	if rep.DeletedRows["events"] != 3 {
		t.Fatalf("DeletedRows[events] = %d, want 3", rep.DeletedRows["events"])
	}

	// 验证目标库数据与源库完全一致。
	ev1, err := dstLog.Read(ctx, sid1, 0, 100)
	mustSucceed(t, err)
	if len(ev1) != 23 || ev1[22].GetId() != "s1-23" {
		t.Fatalf("sid1 events on dst = %d", len(ev1))
	}
	evNew, err := dstLog.Read(ctx, sidNew, 0, 10)
	mustSucceed(t, err)
	if len(evNew) != 1 || evNew[0].GetId() != "new-1" {
		t.Fatalf("sidNew events on dst = %d", len(evNew))
	}
	evDel, err := dstLog.Read(ctx, sidDeleted, 0, 10)
	mustSucceed(t, err)
	if len(evDel) != 0 {
		t.Fatalf("deleted session resurrected on dst: %d events", len(evDel))
	}
}

func TestMoveSlotsPreCopyAbortDrainCleansDestination(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	src, ns := pgtest.FreshDatabase(t)
	dst, _ := pgtest.FreshDatabase(t)
	user, sid, slot := pickUserAndSession(t, func(s int) bool { return s < 128 })
	slots := []int{slot}
	mustSucceed(t, pg.SetSlotFences(ctx, dst, slots, shard.SlotFenced, 0))

	_, err := pglog.New(src, ns).Append(ctx, lifecycle.SessionOnly(sid), 0, nil, &v2.Event{
		Id:      "ev-1",
		Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "demo", EndUser: user}},
	})
	mustSucceed(t, err)

	// 持有一条未释放的队列租约，迫使排空超时并触发 AbortOnDrainTimeout。
	now := clock.NewFake(time.Now().UTC())
	q := pgqueue.New(src, now, pgqueue.Sessions)
	mustSucceed(t, q.Enqueue(ctx, sid, workqueue.Class{BusinessLine: "demo", Priority: workqueue.Interactive}))
	lease, err := q.Claim(ctx, "worker-1", time.Minute, workqueue.Pool{})
	mustSucceed(t, err)

	opts := reshard.Options{
		TargetShard:         1,
		RequireEmpty:        true,
		PreCopy:             true,
		DrainTimeout:        50 * time.Millisecond,
		PollInterval:        10 * time.Millisecond,
		AbortOnDrainTimeout: true,
	}
	_, err = reshard.MoveSlots(ctx, src, dst, slots, opts)
	if err == nil || !strings.Contains(err.Error(), "did not drain") {
		t.Fatalf("expected drain timeout, got %v", err)
	}
	// AbortDrain 应清理目标端 Pre-Copy 写入的数据，使下一次 RequireEmpty=true 重试可直接成功。
	var dstEvents int
	mustSucceed(t, dst.QueryRow(ctx, "SELECT count(*) FROM events WHERE session_id=$1", sid).Scan(&dstEvents))
	if dstEvents != 0 {
		t.Fatalf("expected destination events cleaned after AbortDrain, got %d", dstEvents)
	}
	mustSucceed(t, q.Release(ctx, lease, true))
	opts.DrainTimeout = 5 * time.Second
	rep, err := reshard.MoveSlots(ctx, src, dst, slots, opts)
	mustSucceed(t, err)
	if !rep.EventsMatch || rep.PreCopyRows["events"] != 1 {
		t.Fatalf("retry after abort failed: %+v", rep)
	}
}

func TestPurgeFencedVerificationAndCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	src, ns := pgtest.FreshDatabase(t)
	dst, _ := pgtest.FreshDatabase(t)
	other, _ := pgtest.FreshDatabase(t)

	userMove, sidMove, slotMove := pickUserAndSession(t, func(s int) bool { return s < 128 })
	userKeep, sidKeep, slotKeep := pickUserAndSession(t, func(s int) bool { return s >= 512 })
	moveSlots := []int{slotMove}
	if uSlot := shard.Hash(userMove); uSlot != slotMove {
		moveSlots = append(moveSlots, uSlot)
	}
	mustSucceed(t, pg.SetSlotFences(ctx, dst, moveSlots, shard.SlotFenced, 0))

	srcLog := pglog.New(src, ns)
	for _, tc := range []struct {
		user, sid string
	}{
		{userMove, sidMove},
		{userKeep, sidKeep},
	} {
		_, err := srcLog.Append(ctx, lifecycle.SessionOnly(tc.sid), 0, nil, &v2.Event{
			Id:      "ev1",
			Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "demo", EndUser: tc.user}},
		})
		mustSucceed(t, err)
	}

	// 1. Fail-Closed：未迁出（active）或未绑定迁出批次的 fenced 槽位必须拒绝清理。
	if _, err := reshard.PurgeFenced(ctx, src, moveSlots, reshard.PurgeOptions{}); !errors.Is(err, reshard.ErrOwnership) {
		t.Fatalf("active slot purge should fail with ErrOwnership, got %v", err)
	}
	if _, err := reshard.PurgeFenced(ctx, dst, moveSlots, reshard.PurgeOptions{}); !errors.Is(err, reshard.ErrOwnership) {
		t.Fatalf("unmoved standby fenced slot purge should fail with ErrOwnership, got %v", err)
	}

	// 2. 迁出但不立即清理源库（PurgeSource=false）。
	moveRep, err := reshard.MoveSlots(ctx, src, dst, moveSlots, reshard.Options{
		TargetShard:  1,
		RequireEmpty: true,
		PreCopy:      true,
		PurgeSource:  false,
	})
	mustSucceed(t, err)

	// 3. Fail-Closed：错误的 ExpectedMoveID、过高的 MinGeneration、或未激活的 VerifyDestination 均拒绝清理。
	if _, err := reshard.PurgeFenced(ctx, src, moveSlots, reshard.PurgeOptions{ExpectedMoveID: "00000000-0000-0000-0000-000000000000"}); !errors.Is(err, reshard.ErrOwnership) {
		t.Fatalf("wrong move_id should fail: %v", err)
	}
	if _, err := reshard.PurgeFenced(ctx, src, moveSlots, reshard.PurgeOptions{MinGeneration: 2}); !errors.Is(err, reshard.ErrOwnership) {
		t.Fatalf("high min_generation should fail: %v", err)
	}
	if _, err := reshard.PurgeFenced(ctx, src, moveSlots, reshard.PurgeOptions{VerifyDestination: other}); !errors.Is(err, reshard.ErrOwnership) {
		t.Fatalf("wrong VerifyDestination should fail: %v", err)
	}

	// 4. DryRun 统计待清理行数且不删除任何数据。
	dryRep, err := reshard.PurgeFenced(ctx, src, moveSlots, reshard.PurgeOptions{
		ExpectedMoveID:    moveRep.MoveID,
		MinGeneration:     1,
		VerifyDestination: dst,
		DryRun:            true,
	})
	mustSucceed(t, err)
	if !dryRep.DryRun || dryRep.PurgedRows["events"] != 1 || dryRep.MoveID != moveRep.MoveID {
		t.Fatalf("unexpected dry-run purge report: %+v", dryRep)
	}
	var srcBefore int
	mustSucceed(t, src.QueryRow(ctx, "SELECT count(*) FROM events WHERE session_id=$1", sidMove).Scan(&srcBefore))
	if srcBefore != 1 {
		t.Fatalf("dry-run modified source: %d", srcBefore)
	}

	// 5. 正式清理：仅清除已迁出槽位数据，保留非迁出槽位数据与 slot_fences 围栏状态。
	purgeRep, err := reshard.PurgeFenced(ctx, src, moveSlots, reshard.PurgeOptions{
		ExpectedMoveID:    moveRep.MoveID,
		MinGeneration:     1,
		VerifyDestination: dst,
	})
	mustSucceed(t, err)
	if purgeRep.PurgedRows["events"] != 1 || purgeRep.Generation != 1 || purgeRep.MoveID != moveRep.MoveID {
		t.Fatalf("unexpected purge report: %+v", purgeRep)
	}
	var moveCnt, keepCnt int
	mustSucceed(t, src.QueryRow(ctx, "SELECT count(*) FROM events WHERE session_id=$1", sidMove).Scan(&moveCnt))
	mustSucceed(t, src.QueryRow(ctx, "SELECT count(*) FROM events WHERE session_id=$1", sidKeep).Scan(&keepCnt))
	if moveCnt != 0 || keepCnt != 1 {
		t.Fatalf("unexpected remaining counts on src: move=%d keep=%d (keepSlot=%d)", moveCnt, keepCnt, slotKeep)
	}
	// 清理后源库槽位必须仍保持 fenced，且保留 generation/move_id，禁止复活写入。
	var state, gotMove string
	var gen int64
	mustSucceed(t, src.QueryRow(ctx, "SELECT state, generation, coalesce(move_id::text,'') FROM slot_fences WHERE slot=$1", slotMove).Scan(&state, &gen, &gotMove))
	if state != string(shard.SlotFenced) || gen != 1 || gotMove != moveRep.MoveID {
		t.Fatalf("slot fence corrupted after purge: state=%q gen=%d move=%q", state, gen, gotMove)
	}
	if _, err := srcLog.Append(ctx, lifecycle.SessionOnly(sidMove), 0, nil, &v2.Event{
		Id:      "revive",
		Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "demo", EndUser: userMove}},
	}); !pg.IsUnavailable(err) {
		t.Fatalf("purged fenced slot accepted write: %v", err)
	}
}
