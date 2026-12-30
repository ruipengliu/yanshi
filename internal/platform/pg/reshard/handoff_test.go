package reshard_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/grant/pggrant"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation/pgrevocation"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/pg/reshard"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func mustSucceed(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestMoveSlotsCommitRetryAndReturn(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	src, ns := pgtest.FreshDatabase(t)
	dst, nd := pgtest.FreshDatabase(t)
	user, sid, slot := pickUserAndSession(t, func(s int) bool { return s < 128 })
	slots := []int{slot}
	a, b := pglog.New(src, ns), pglog.New(dst, nd)
	_, err := a.Append(ctx, lifecycle.SessionOnly(sid), 0, nil, &v2.Event{Id: "first", Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "demo", EndUser: user}}})
	mustSucceed(t, err)
	opts := reshard.Options{TargetShard: 1, DrainTimeout: 100 * time.Millisecond}
	if _, err = reshard.MoveSlots(ctx, src, dst, slots, opts); !errors.Is(err, reshard.ErrOwnership) {
		t.Fatalf("unfenced destination: %v", err)
	}
	mustSucceed(t, pg.SetSlotFences(ctx, dst, slots, shard.SlotFenced, 0))

	tx, err := src.Begin(ctx)
	mustSucceed(t, err)
	defer tx.Rollback(context.Background())
	next := func(id string) *v2.Event {
		return &v2.Event{Id: id, Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: id, InputId: id}}}
	}
	_, err = a.Append(pg.WithTx(ctx, src, tx), lifecycle.SessionOnly(sid), 1, nil, next("second"))
	mustSucceed(t, err)
	rep, err := reshard.MoveSlots(ctx, src, dst, slots, opts)
	var lock *pgconn.PgError
	if !errors.As(err, &lock) || lock.Code != "55P03" || rep.EventsMatch {
		t.Fatalf("late commit did not block migration: %+v %v", rep, err)
	}
	mustSucceed(t, tx.Commit(ctx))
	opts.DrainTimeout = 2 * time.Second
	rep, err = reshard.MoveSlots(ctx, src, dst, slots, opts)
	mustSucceed(t, err)
	if !rep.EventsMatch || rep.Generation != 1 || rep.DeltaRows["events"] != 2 {
		t.Fatalf("missing late commit: %+v", rep)
	}
	_, err = b.Append(ctx, lifecycle.SessionOnly(sid), 2, nil, next("third"))
	mustSucceed(t, err)
	var epoch, after string
	mustSucceed(t, dst.QueryRow(ctx, "SELECT stream_epoch FROM outbox_stream").Scan(&epoch))
	rep, err = reshard.MoveSlots(ctx, src, dst, slots, opts)
	mustSucceed(t, err)
	mustSucceed(t, dst.QueryRow(ctx, "SELECT stream_epoch FROM outbox_stream").Scan(&after))
	if !rep.AlreadyMoved || len(rep.DeletedRows) > 0 || epoch != after {
		t.Fatalf("replay changed destination: %+v", rep)
	}
	events, err := b.Read(ctx, sid, 0, 10)
	mustSucceed(t, err)
	if len(events) != 3 || events[1].GetId() != "second" || events[2].GetId() != "third" {
		t.Fatalf("missing acknowledged writes: %d events", len(events))
	}
	_, err = reshard.MoveSlots(ctx, dst, src, slots, reshard.Options{Generation: 1, TargetShard: 0})
	mustSucceed(t, err)
	if _, err = reshard.MoveSlots(ctx, src, dst, slots, opts); !errors.Is(err, reshard.ErrOwnership) {
		t.Fatalf("outdated command after return: %v", err)
	}
	events, err = a.Read(ctx, sid, 0, 10)
	mustSucceed(t, err)
	if len(events) != 3 || events[2].GetId() != "third" {
		t.Fatal("return did not preserve new writes")
	}
}

func TestMoveSlotsStaleConsent(t *testing.T) {
	ctx := t.Context()
	src, ns := pgtest.FreshDatabase(t)
	dst, nd := pgtest.FreshDatabase(t)
	user, _, _ := pickUserAndSession(t, func(s int) bool { return s < 128 })
	v1, err := shard.ParseDeployment([]byte(`{"version":"v1","table":{"shards":[0,1],"ranges":[{"first":0,"last":511,"shard":0},{"first":512,"last":1023,"shard":1}]}}`))
	mustSucceed(t, err)
	v2loc, err := shard.ParseDeployment([]byte(`{"version":"v2","table":{"shards":[0,1],"ranges":[{"first":0,"last":127,"shard":1},{"first":128,"last":511,"shard":0},{"first":512,"last":1023,"shard":1}]}}`))
	mustSucceed(t, err)
	mustSucceed(t, pg.BindShardSlots(ctx, src, v1, 0))
	mustSucceed(t, pg.BindShardSlots(ctx, dst, v1, 1))
	clk := clock.Real{}
	parts := map[int]wiring.Stores{0: pgwiring.PostgresShard(src, ns, clk, v1, 0), 1: pgwiring.PostgresShard(dst, nd, clk, v1, 1)}
	stores, err := wiring.Sharded(ctx, v1, parts, wiring.ShardOptions{})
	mustSucceed(t, err)
	svc := wiring.New(stores, wiring.Options{Clock: clk, Security: wiring.SecurityOptions{ConsentEnabled: func(string, consent.Kind) bool { return true }}}).Service
	_, err = svc.PutConsent(ctx, "demo", user, "example")
	mustSucceed(t, err)
	_, err = reshard.MoveSlots(ctx, src, dst, v1.Slots(0)[:128], reshard.Options{TargetShard: 1})
	mustSucceed(t, err)
	mustSucceed(t, pg.BindShardSlots(ctx, src, v1, 0))
	if _, err = svc.DeleteConsent(ctx, "demo", user, "example"); !shard.IsFenced(err) {
		t.Fatalf("old owner withdrawal: %v", err)
	}
	if at, err := svc.GetAuthoritativeConsent(ctx, "demo", user, "example"); !shard.IsFenced(err) || !at.IsZero() {
		t.Fatalf("stale authority read: %v", err)
	}
	// 空结果也必须拒绝，否则旧路由会把读错分片解释成“从未撤回或删除”。
	grants := pggrant.New(src)
	if _, err := grants.ToReader(ctx, user, "other"); !shard.IsFenced(err) {
		t.Fatalf("stale grant query: %v", err)
	}
	revocations := pgrevocation.Store{Pool: src}
	key := revocation.Key{BusinessLine: "demo", EndUser: user, Kind: "grant", ID: "other"}
	if _, _, err := revocations.Get(ctx, key); !shard.IsFenced(err) {
		t.Fatalf("stale revocation query: %v", err)
	}
	deletions := pglifecycle.Deletions{Pool: src}
	if _, err := deletions.GetEndUser(ctx, "demo", user); !shard.IsFenced(err) {
		t.Fatalf("stale deletion query: %v", err)
	}
	_, err = src.Exec(ctx, "DELETE FROM end_user_consents WHERE end_user=$1", user)
	if !pg.IsUnavailable(err) {
		t.Fatalf("unguarded direct delete: %v", err)
	}
	mustSucceed(t, stores.SwapLocator(v2loc))
	if at, err := svc.GetAuthoritativeConsent(ctx, "demo", user, "example"); err != nil || at.IsZero() {
		t.Fatalf("original consent lost: %v", err)
	}
	_, err = svc.DeleteConsent(ctx, "demo", user, "example")
	mustSucceed(t, err)
	if at, err := svc.GetAuthoritativeConsent(ctx, "demo", user, "example"); err != nil || !at.IsZero() {
		t.Fatalf("withdrawal ineffective: %v", err)
	}
}

// 故意在目标库提交时失败，让源库已经封写但目标库完全回滚，验证重放恢复。
func TestMoveSlotsRecoverAfterSourceCommit(t *testing.T) {
	ctx := t.Context()
	src, _ := pgtest.Fresh(t)
	dst, _ := pgtest.Fresh(t)
	other, _ := pgtest.Fresh(t)
	_, sid, slot := pickUserAndSession(t, func(s int) bool { return s < 128 })
	slots := []int{slot}
	opts := reshard.Options{TargetShard: 1, PurgeSource: true}
	mustSucceed(t, pg.SetSlotFences(ctx, dst, slots, shard.SlotFenced, 0))
	mustSucceed(t, pg.SetSlotFences(ctx, other, slots, shard.SlotFenced, 0))
	_, err := src.Exec(ctx, "INSERT INTO events(session_id,seq,data) VALUES($1,1,'abc')", sid)
	mustSucceed(t, err)
	_, err = dst.Exec(ctx, `CREATE FUNCTION abort_activation() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION USING ERRCODE='YS002', MESSAGE='test activation failure'; END $$;
        CREATE CONSTRAINT TRIGGER abort_activation AFTER UPDATE ON outbox_stream
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION abort_activation()`)
	mustSucceed(t, err)
	rep, err := reshard.MoveSlots(ctx, src, dst, slots, opts)
	var failed *pgconn.PgError
	if !errors.As(err, &failed) || failed.Code != "YS002" || rep.EventsMatch {
		t.Fatalf("activation failure: %+v %v", rep, err)
	}
	var source, target int
	mustSucceed(t, src.QueryRow(ctx, "SELECT count(*) FROM events").Scan(&source))
	mustSucceed(t, dst.QueryRow(ctx, "SELECT count(*) FROM events").Scan(&target))
	if source != 1 || target != 0 {
		t.Fatalf("partial commit: source=%d target=%d", source, target)
	}
	_, err = src.Exec(ctx, "DELETE FROM events WHERE session_id=$1", sid)
	if !pg.IsUnavailable(err) {
		t.Fatalf("source writable during recovery: %v", err)
	}
	_, err = dst.Exec(ctx, "INSERT INTO events(session_id,seq,data) VALUES($1,2,'xyz')", sid)
	if !pg.IsUnavailable(err) {
		t.Fatalf("destination writable during recovery: %v", err)
	}
	if _, err = reshard.MoveSlots(ctx, src, other, slots, opts); !errors.Is(err, reshard.ErrOwnership) {
		t.Fatalf("other target accepted: %v", err)
	}
	_, err = dst.Exec(ctx, "DROP TRIGGER abort_activation ON outbox_stream; DROP FUNCTION abort_activation()")
	mustSucceed(t, err)
	rep, err = reshard.MoveSlots(ctx, src, dst, slots, opts)
	mustSucceed(t, err)
	if !rep.EventsMatch || rep.PurgedRows["events"] != 1 || rep.DeltaRows["events"] != 1 {
		t.Fatalf("recovery: %+v", rep)
	}
}

// 行数和最大序号不变时也必须发现内容出错，且不能据此清理源库。
func TestMoveSlotsRejectCorruptCopy(t *testing.T) {
	ctx := t.Context()
	src, _ := pgtest.Fresh(t)
	dst, _ := pgtest.Fresh(t)
	_, sid, slot := pickUserAndSession(t, func(s int) bool { return s < 128 })
	slots := []int{slot}
	mustSucceed(t, pg.SetSlotFences(ctx, dst, slots, shard.SlotFenced, 0))
	_, err := src.Exec(ctx, "INSERT INTO events(session_id,seq,data) VALUES($1,1,'good')", sid)
	mustSucceed(t, err)
	_, err = dst.Exec(ctx, `CREATE FUNCTION corrupt_event() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN NEW.data:='bad'; RETURN NEW; END $$;
        CREATE TRIGGER corrupt_event BEFORE INSERT ON events FOR EACH ROW EXECUTE FUNCTION corrupt_event()`)
	mustSucceed(t, err)
	t.Cleanup(func() {
		if _, err := dst.Exec(context.Background(), "DROP TRIGGER corrupt_event ON events; DROP FUNCTION corrupt_event()"); err != nil {
			t.Error(err)
		}
	})
	rep, err := reshard.MoveSlots(ctx, src, dst, slots, reshard.Options{TargetShard: 1, PurgeSource: true})
	if err == nil || !strings.Contains(err.Error(), "content mismatch in events") || rep.EventsMatch {
		t.Fatalf("corruption: %+v %v", rep, err)
	}
	var good bool
	mustSucceed(t, src.QueryRow(ctx, "SELECT data='good' FROM events WHERE session_id=$1", sid).Scan(&good))
	if !good {
		t.Fatal("source changed")
	}
	_, err = src.Exec(ctx, "INSERT INTO events(session_id,seq,data) VALUES($1,2,'next')", sid)
	mustSucceed(t, err)
}

// 任一端丢失围栏触发器时，即便待迁表是空的也必须原地中止。
func TestMoveSlotsRequiresBothGuards(t *testing.T) {
	ctx := t.Context()
	src, _ := pgtest.Fresh(t)
	dst, _ := pgtest.Fresh(t)
	_, sid, slot := pickUserAndSession(t, func(s int) bool { return s < 128 })
	slots := []int{slot}
	mustSucceed(t, pg.SetSlotFences(ctx, dst, slots, shard.SlotFenced, 0))
	for _, side := range []string{"source", "destination"} {
		t.Run(side, func(t *testing.T) {
			pool := src
			if side == "destination" {
				pool = dst
			}
			_, err := pool.Exec(ctx, "ALTER TABLE events DISABLE TRIGGER slot_guard")
			mustSucceed(t, err)
			defer func() {
				_, err := pool.Exec(ctx, "ALTER TABLE events ENABLE TRIGGER slot_guard")
				mustSucceed(t, err)
			}()
			_, err = reshard.MoveSlots(ctx, src, dst, slots, reshard.Options{TargetShard: 1})
			if err == nil || !strings.Contains(err.Error(), side+": reshard: invalid slot guard on events") {
				t.Fatalf("disabled trigger: %v", err)
			}
			mustSucceed(t, pg.CheckSlotFence(ctx, src, sid))
			if err := pg.CheckSlotFence(ctx, dst, sid); !shard.IsFenced(err) {
				t.Fatalf("destination unexpectedly open: %v", err)
			}
		})
	}
}

// 两端必须一起确认同一完整批次，预检不得留下会阻塞其他迁槽的预留。
func TestMoveSlotsReservationAndBatchRetry(t *testing.T) {
	ctx := t.Context()
	src, _ := pgtest.Fresh(t)
	dst, _ := pgtest.Fresh(t)
	other, _ := pgtest.Fresh(t)
	slots := []int{0, 1}
	mustSucceed(t, pg.SetSlotFences(ctx, dst, slots, shard.SlotFenced, 0))
	_, err := src.Exec(ctx, `INSERT INTO work_items(session_id,leased,holder,token,lease_expires,ord,business_line,priority,ready_at)
        VALUES ('ses_v1_000_000_a',true,'owner',1,now()+interval '1 minute',1,'bl',2,now())`)
	mustSucceed(t, err)
	opts := reshard.Options{TargetShard: 1, RequireEmpty: true, DryRun: true, DrainTimeout: 100 * time.Millisecond}
	report, err := reshard.MoveSlots(ctx, src, dst, slots, opts)
	mustSucceed(t, err)
	if report.PreCopyRows["work_items"] != 1 || report.MoveID != "" {
		t.Fatal("invalid dry run", report)
	}
	var reserved bool
	mustSucceed(t, dst.QueryRow(ctx, "SELECT EXISTS(SELECT FROM slot_fences WHERE incoming_id IS NOT NULL)").Scan(&reserved))
	if fences, err := pg.ListSlotFences(ctx, src); err != nil || len(fences) != 0 || reserved {
		t.Fatalf("dry run changed ownership: %v %v %v", fences, reserved, err)
	}
	opts.DryRun = false
	pending, err := reshard.MoveSlots(ctx, src, dst, slots, opts)
	if err == nil || !strings.Contains(err.Error(), "did not drain") || pending.MoveID == "" {
		t.Fatalf("missing reservation: %+v %v", pending, err)
	}
	if _, err = reshard.MoveSlots(ctx, src, dst, slots[1:], opts); !errors.Is(err, reshard.ErrOwnership) {
		t.Fatalf("subset accepted: %v", err)
	}
	if _, err = reshard.MoveSlots(ctx, other, dst, slots, opts); !errors.Is(err, reshard.ErrOwnership) {
		t.Fatalf("conflicting source accepted: %v", err)
	}
	_, err = src.Exec(ctx, "UPDATE work_items SET leased=false")
	mustSucceed(t, err)
	report, err = reshard.MoveSlots(ctx, src, dst, []int{1, 0}, opts)
	mustSucceed(t, err)
	if !report.EventsMatch || report.MoveID != pending.MoveID {
		t.Fatalf("resumed another batch: %+v", report)
	}
}

func TestMoveSlotsDrainBlocksNewSessionAndAbort(t *testing.T) {
	ctx := t.Context()
	src, _ := pgtest.Fresh(t)
	dst, _ := pgtest.Fresh(t)
	slots := []int{0}
	mustSucceed(t, pg.SetSlotFences(ctx, dst, slots, shard.SlotFenced, 0))
	_, err := src.Exec(ctx, `INSERT INTO work_items(session_id,leased,holder,token,lease_expires,ord,business_line,priority,ready_at)
        VALUES ('ses_v1_000_000_held',true,'owner',1,now()+interval '1 minute',1,'bl',2,now())`)
	mustSucceed(t, err)
	// 验证 AbortOnDrainTimeout 会在超时后自动回滚 source draining 并清除 target 预留。
	opts := reshard.Options{TargetShard: 1, DrainTimeout: 100 * time.Millisecond, AbortOnDrainTimeout: true}
	_, err = reshard.MoveSlots(ctx, src, dst, slots, opts)
	if err == nil || !strings.Contains(err.Error(), "did not drain") {
		t.Fatalf("expected drain timeout, got %v", err)
	}
	fences, err := pg.ListSlotFences(ctx, src)
	mustSucceed(t, err)
	if len(fences) != 0 {
		t.Fatalf("source stayed fenced after AbortOnDrainTimeout: %+v", fences)
	}
	var reserved bool
	mustSucceed(t, dst.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM slot_fences WHERE incoming_id IS NOT NULL)").Scan(&reserved))
	if reserved {
		t.Fatal("destination incoming_id was not cleared after AbortOnDrainTimeout")
	}
	// 手动进入 draining 状态后，新建 seq=1 被阻断，AbortDrain 恢复可写。
	opts.AbortOnDrainTimeout = false
	pending, err := reshard.MoveSlots(ctx, src, dst, slots, opts)
	if err == nil || pending.MoveID == "" {
		t.Fatalf("expected draining reservation, got %+v %v", pending, err)
	}
	if _, err := src.Exec(ctx, `INSERT INTO events(session_id,seq,data) VALUES('ses_v1_000_000_new',1,'x')`); !pg.IsUnavailable(err) {
		t.Fatalf("new session seq=1 was allowed during draining: %v", err)
	}
	mustSucceed(t, reshard.AbortDrain(ctx, src, dst, slots, opts))
	if _, err := src.Exec(ctx, `INSERT INTO events(session_id,seq,data) VALUES('ses_v1_000_000_new',1,'x')`); err != nil {
		t.Fatalf("new session seq=1 still blocked after AbortDrain: %v", err)
	}
}

func TestMoveSlotsRequiresReadGuard(t *testing.T) {
	ctx := t.Context()
	src, _ := pgtest.Fresh(t)
	dst, _ := pgtest.Fresh(t)
	_, sid, slot := pickUserAndSession(t, func(s int) bool { return s < 128 })
	slots := []int{slot}
	mustSucceed(t, pg.SetSlotFences(ctx, dst, slots, shard.SlotFenced, 0))
	_, err := dst.Exec(ctx, "ALTER TABLE slot_fences DISABLE TRIGGER slot_change")
	mustSucceed(t, err)
	defer func() {
		_, err := dst.Exec(ctx, "ALTER TABLE slot_fences ENABLE ALWAYS TRIGGER slot_change")
		mustSucceed(t, err)
	}()
	if _, err := reshard.MoveSlots(ctx, src, dst, slots, reshard.Options{TargetShard: 1, DryRun: true}); err == nil || !strings.Contains(err.Error(), "invalid slot change guard") {
		t.Fatalf("disabled read guard: %v", err)
	}
	mustSucceed(t, pg.CheckSlotFence(ctx, src, sid))
	if err := pg.CheckSlotFence(ctx, dst, sid); !shard.IsFenced(err) {
		t.Fatalf("destination unexpectedly open: %v", err)
	}
}
