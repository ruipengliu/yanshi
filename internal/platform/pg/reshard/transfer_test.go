package reshard_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/effect/pgeffect"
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

func TestMoveSlotsLateCommit(t *testing.T) {
	ctx := t.Context()
	src, n := pgtest.FreshDatabase(t)
	dst, _ := pgtest.FreshDatabase(t)
	user, sid, slot := pickUserAndSession(t, func(s int) bool { return s < 128 })
	mustSucceed(t, pg.SetSlotFences(ctx, dst, []int{slot}, shard.SlotFenced, 0))
	tx, err := src.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err = pglog.New(src, n).Append(pg.WithTx(ctx, src, tx), lifecycle.SessionOnly(sid), 0, nil, &v2.Event{Id: "first", Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "b", EndUser: user}}}); err != nil {
		t.Fatal(err)
	}
	// 等到迁移事务确实在等待这个写者，再放行提交，避免靠 sleep 猜测交错。
	done := make(chan error, 1)
	go func() {
		_, err := reshard.MoveSlots(ctx, src, dst, []int{slot}, reshard.Options{TargetShard: 1})
		done <- err
	}()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var blocked bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted AND locktype='transactionid' AND transactionid=pg_current_xact_id()::xid)").Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("migration bypassed in-flight transaction: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("migration never waited for writer")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var a, b int
	sql := "SELECT count(*) FROM events WHERE session_id=$1"
	if err = src.QueryRow(ctx, sql, sid).Scan(&a); err != nil {
		t.Fatal(err)
	}
	if err = dst.QueryRow(ctx, sql, sid).Scan(&b); err != nil {
		t.Fatal(err)
	}
	if a != 1 || b != 1 {
		t.Error("committed event absent at destination")
	}
}

func TestMoveSlotsRetryAfterCutover(t *testing.T) {
	ctx := t.Context()
	src, n := pgtest.FreshDatabase(t)
	dst, m := pgtest.FreshDatabase(t)
	user, sid, slot := pickUserAndSession(t, func(s int) bool { return s < 128 })
	mustSucceed(t, pg.SetSlotFences(ctx, dst, []int{slot}, shard.SlotFenced, 0))
	if _, err := pglog.New(src, n).Append(ctx, lifecycle.SessionOnly(sid), 0, nil, &v2.Event{Id: "first", Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "b", EndUser: user}}}); err != nil {
		t.Fatal(err)
	}
	move := func() reshard.Report {
		rep, err := reshard.MoveSlots(ctx, src, dst, []int{slot}, reshard.Options{TargetShard: 1})
		if err != nil {
			t.Fatal(err)
		}
		return rep
	}
	first := move()
	var before, after string
	if err := dst.QueryRow(ctx, "SELECT stream_epoch FROM outbox_stream").Scan(&before); err != nil {
		t.Fatal(err)
	}
	if _, err := pglog.New(dst, m).Append(ctx, lifecycle.SessionOnly(sid), 1, nil, &v2.Event{Id: "second", Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec", InputId: "in"}}}); err != nil {
		t.Fatal(err)
	}
	rep := move()
	var events int
	if err := dst.QueryRow(ctx, "SELECT stream_epoch,(SELECT count(*) FROM events WHERE session_id=$1) FROM outbox_stream", sid).Scan(&after, &events); err != nil {
		t.Fatal(err)
	}
	if !rep.AlreadyApplied || rep.MoveID != first.MoveID || before != after || events != 2 {
		t.Fatal("retry changed destination")
	}
	if _, err := src.Exec(ctx, "DELETE FROM events WHERE session_id=$1", sid); !pg.IsUnavailable(err) {
		t.Fatalf("sealed source accepted delete: %v", err)
	}

}

func TestMoveSlotsPrecopyVisibility(t *testing.T) {
	ctx := t.Context()
	src, _ := pgtest.FreshDatabase(t)
	dst, _ := pgtest.FreshDatabase(t)
	_, sid, slot := pickUserAndSession(t, func(s int) bool { return s < 128 })
	mustSucceed(t, pg.SetSlotFences(ctx, dst, []int{slot}, shard.SlotFenced, 0))
	now := clock.NewFake(time.Now().UTC())
	q := pgqueue.New(src, now, pgqueue.Sessions)
	class := workqueue.Class{BusinessLine: "b", Priority: workqueue.Interactive}
	if err := q.Enqueue(ctx, sid, class); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Claim(ctx, "hold", time.Minute, workqueue.Pool{}); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, sid+"x", class); err != nil {
		t.Fatal(err)
	}
	_, err := reshard.MoveSlots(ctx, src, dst, []int{slot}, reshard.Options{TargetShard: 1, DrainTimeout: time.Millisecond, PollInterval: time.Millisecond})
	if err == nil || !strings.Contains(err.Error(), "did not drain") {
		t.Fatalf("expected drain timeout, got %v", err)
	}
	// 即使候选在围栏提交之前已选出，写入新令牌也必须被锁定读拦截。
	if _, err := src.Exec(ctx, "UPDATE work_items SET leased=true,token=42,lease_expires=now()+interval '1 minute' WHERE session_id=$1", sid+"x"); !pg.IsUnavailable(err) {
		t.Fatalf("issued stale claim: %v", err)
	}
	lease, err := pgqueue.New(dst, now, pgqueue.Sessions).Claim(ctx, "new", time.Minute, workqueue.Pool{})
	if err != nil && !errors.Is(err, workqueue.ErrEmpty) && !shard.IsFenced(err) {
		t.Fatal(err)
	}
	if lease != nil {
		t.Error("destination claimed work before cutover")
	}
}

func TestReconcileAfterFence(t *testing.T) {
	ctx := t.Context()
	src, _ := pgtest.FreshDatabase(t)
	_, sid, slot := pickUserAndSession(t, func(s int) bool { return s < 128 })
	clk := clock.NewFake(time.Now().UTC())
	ledger, _ := pgeffect.New(src, clk, nil)
	id, err := ids.Random().ForSession("eff", sid)
	if err != nil {
		t.Fatal(err)
	}
	key := effect.Key{SessionID: sid, EffectID: id}
	if _, err := ledger.Create(ctx, effect.Effect{
		Key: key, ExecID: "exec", AdapterID: effect.NodeAdapterID, CapabilityID: "cap", CapabilityVersion: "v1",
		IdempotencyMode: v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY, IdempotencyWindowSeconds: 60,
		ReconcileMode: v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID,
		DispatchStage: effect.Ready, ParamsSHA256: strings.Repeat("c", 64), ProjectionSHA256: strings.Repeat("d", 64),
		Recipient: "r1", Resource: "res1", ReconcileUntil: clk.Now().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.MarkDispatchStarted(ctx, key, effect.Dispatch{}); err != nil {
		t.Fatal(err)
	}
	clk.Advance(5 * time.Minute)
	if err := pg.SetSlotFences(ctx, src, []int{slot}, shard.SlotFenced, 1); err != nil {
		t.Fatal(err)
	}
	rows, err := ledger.ClaimDueReconciles(ctx, time.Minute, 1)
	if err != nil && !shard.IsFenced(err) {
		t.Fatal(err)
	}
	if len(rows) > 0 {
		t.Errorf("fenced shard issued %d new reconcile lease(s)", len(rows))
	}
}

// 覆盖新表遗漏触发器、键列写错及 SQL 与 Go 的编码漂移。
func TestSlotGuardCoverage(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	for name, k := range pg.Tables {
		if k.Class == pg.Global {
			continue
		}
		var matches bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT FROM pg_trigger WHERE tgrelid=to_regclass($1) AND tgname='slot_guard'
 AND tgfoid='guard_slot_write()'::regprocedure AND tgenabled='O'
 AND tgargs=convert_to($2,'UTF8')||decode('00','hex') AND tgtype=CASE WHEN $1='outbox' THEN 23 ELSE 31 END)`, name, k.Column).Scan(&matches); err != nil || !matches {
			t.Errorf("%s guard: match=%t err=%v", name, matches, err)
		}
	}
	var ok bool
	if err := pool.QueryRow(ctx, `WITH slots AS (SELECT n,'ses_v1_0'||substr('0123456789abcdefghijklmnopqrstuv',n/32+1,1)||substr('0123456789abcdefghijklmnopqrstuv',n%32+1,1)||'_0vv_test-ABC_23' AS id FROM generate_series(0,1023) n)
 SELECT bool_and(yanshi_session_slot(id) IS NOT DISTINCT FROM n AND yanshi_session_slot('sbx_'||id) IS NOT DISTINCT FROM n) FROM slots`).Scan(&ok); err != nil || !ok {
		t.Fatalf("session slot encoding: %v", err)
	}
	for _, user := range []string{"alice", "用户-甲", "José"} {
		var slot int
		if err := pool.QueryRow(ctx, "SELECT yanshi_user_slot($1)", user).Scan(&slot); err != nil || slot != shard.Hash(user) {
			t.Errorf("user slot mismatch: %v", err)
		}
	}
}

func TestMoveSlotsVerificationRollbackAndResume(t *testing.T) {
	ctx := t.Context()
	src, _ := pgtest.Fresh(t)
	dst, _ := pgtest.Fresh(t)
	_, sid, slot := pickUserAndSession(t, func(int) bool { return true })
	mustSucceed(t, pg.SetSlotFences(ctx, dst, []int{slot}, shard.SlotFenced, 0))
	if _, err := src.Exec(ctx, `INSERT INTO events(session_id,seq,data,schema_version) VALUES($1,1,'a',2)`, sid); err != nil {
		t.Fatal(err)
	}
	// 行数和 seq 不变，目标触发器只篡改内容。
	if _, err := dst.Exec(ctx, `CREATE FUNCTION tamper_event() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.data:='b'; RETURN NEW; END $$;
 CREATE TRIGGER tamper BEFORE INSERT ON events FOR EACH ROW EXECUTE FUNCTION tamper_event()`); err != nil {
		t.Fatal(err)
	}
	move := func() (reshard.Report, error) {
		return reshard.MoveSlots(ctx, src, dst, []int{slot}, reshard.Options{TargetShard: 1, RequireEmpty: true})
	}
	failed, err := move()
	if err == nil || !strings.Contains(err.Error(), "content mismatch") {
		t.Fatalf("expected content mismatch: %v", err)
	}
	var n int
	if err := dst.QueryRow(ctx, "SELECT count(*) FROM events").Scan(&n); err != nil || n != 0 {
		t.Fatalf("unverified data visible: %d %v", n, err)
	}
	if _, err := dst.Exec(ctx, "DROP TRIGGER tamper ON events; DROP FUNCTION tamper_event()"); err != nil {
		t.Fatal(err)
	}
	success, err := move()
	if err != nil || !success.EventsMatch || failed.MoveID != success.MoveID {
		t.Fatalf("resume failed: %v", err)
	}
}

func TestMoveSlotsPreflightProtectsBothStores(t *testing.T) {
	ctx := t.Context()
	src, _ := pgtest.Fresh(t)
	dst, _ := pgtest.Fresh(t)
	_, sid, slot := pickUserAndSession(t, func(int) bool { return true })
	opts := reshard.Options{TargetShard: 1, RequireEmpty: true}
	if _, err := reshard.MoveSlots(ctx, src, src, []int{slot}, opts); err == nil {
		t.Fatal("accepted identical endpoints")
	}
	if _, err := dst.Exec(ctx, `INSERT INTO events(session_id,seq,data,schema_version) VALUES($1,1,'a',2)`, sid); err != nil {
		t.Fatal(err)
	}
	if _, err := reshard.MoveSlots(ctx, src, dst, []int{slot}, opts); err == nil || !strings.Contains(err.Error(), "contains data") {
		t.Fatalf("unexpected preflight: %v", err)
	}
	if fences, err := pg.ListSlotFences(ctx, src); err != nil || len(fences) != 0 {
		t.Fatal("failed preflight fenced source")
	}
}

func TestSlotGuardUsesTableSchema(t *testing.T) {
	ctx := t.Context()
	src, _ := pgtest.Fresh(t)
	_, sid, slot := pickUserAndSession(t, func(int) bool { return true })
	if _, err := src.Exec(ctx, `INSERT INTO events(session_id,seq,data,schema_version) VALUES($1,1,'a',2)`, sid); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Exec(ctx, `UPDATE slot_fences SET state='fenced',target_shard=1 WHERE slot=$1`, slot); err != nil {
		t.Fatal(err)
	}
	tx, err := src.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// 调用者即使在会话的临时 schema 里创建同名可写锁点，也不得覆盖表的真实围栏。
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE slot_fences(slot integer,state text) ON COMMIT DROP`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO pg_temp.slot_fences VALUES($1,'')`, slot); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM events WHERE session_id=$1", sid); !pg.IsUnavailable(err) {
		t.Fatalf("guard resolved outside table schema: %v", err)
	}
}
