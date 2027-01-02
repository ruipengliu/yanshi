package pglog_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

type countedTx struct {
	pgx.Tx
	roundTrips int
}

func (tx *countedTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	tx.roundTrips++
	return tx.Tx.QueryRow(ctx, sql, args...)
}

func (tx *countedTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tx.roundTrips++
	return tx.Tx.Exec(ctx, sql, args...)
}

func (tx *countedTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	tx.roundTrips++
	return tx.Tx.SendBatch(ctx, b)
}

func TestAdvanceWatermarkInAppendTransaction(t *testing.T) {
	const sid = "ses_v1_000_000_advance"
	pool, _ := pgtest.Fresh(t)
	s := pglog.NewInputIndex(pool)
	start := timestamppb.New(time.Unix(1700000000, 0))
	end := timestamppb.New(start.AsTime().Add(time.Minute))
	if err := s.IndexAppend(t.Context(), sid, 0, []*v1.Event{{Id: "start", Time: start, Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "run", InputId: "in"}}}}); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	counter := &countedTx{Tx: tx}
	ctx := pg.WithTx(t.Context(), pool, counter)
	events := []*v1.Event{
		{Time: start, Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			Kind:       v1.EffectKind_EFFECT_KIND_OUTPUT,
			Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: "run"}},
		}}},
		{Time: end, Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{EffectId: "tool"}}},
	}
	if err := s.IndexAppend(ctx, sid, 1, events); err != nil {
		t.Fatal(err)
	}
	if counter.roundTrips != 1 {
		t.Errorf("仅推进水位用了 %d 次数据库往返", counter.roundTrips)
	}
	wm, err := s.Watermark(ctx, sid)
	var curExec string
	var curSeq uint64
	var updatedAt time.Time
	if err == nil {
		err = tx.QueryRow(ctx, `SELECT current_exec_id, current_exec_seq, updated_at FROM input_acceptance_state WHERE session_id = $1`, sid).Scan(&curExec, &curSeq, &updatedAt)
	}
	if err != nil || wm != 3 || curExec != "run" || curSeq != 1 || !updatedAt.Equal(end.AsTime()) {
		t.Fatalf("事务内状态 wm=%d exec=%s/%d at=%v err=%v", wm, curExec, curSeq, updatedAt, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	wm, err = s.Watermark(t.Context(), sid)
	if err == nil {
		err = pool.QueryRow(t.Context(), `SELECT updated_at FROM input_acceptance_state WHERE session_id = $1`, sid).Scan(&updatedAt)
	}
	if err != nil || wm != 1 || !updatedAt.Equal(start.AsTime()) {
		t.Fatalf("回滚后水位发生改变: wm=%d at=%v err=%v", wm, updatedAt, err)
	}
}

func TestInputAppendRoundTripsAndCausality(t *testing.T) {
	const sid = "ses_v1_000_000_causal"
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	s := pglog.NewInputIndex(pool)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	counter := &countedTx{Tx: tx}
	joined := pg.WithTx(ctx, pool, counter)
	ts := timestamppb.New(time.Unix(1700000000, 0))
	page := func(after uint64, events ...*v1.Event) {
		t.Helper()
		counter.roundTrips = 0
		if err := s.IndexAppend(joined, sid, after, events); err != nil {
			t.Fatal(err)
		}
		if counter.roundTrips != 1 {
			t.Fatalf("append after %d took %d round trips", after, counter.roundTrips)
		}
	}
	plain := &v1.Event{Time: ts, Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{}}}
	input := func(id string, steered bool) *v1.Event {
		return &v1.Event{Id: "e-" + id, Time: ts, Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "run", InputId: id, Steered: steered}}}
	}
	check := func(id string, through, seq uint64) {
		t.Helper()
		rows, err := s.Lookup(joined, sid, id, through)
		if err != nil {
			t.Fatal(err)
		}
		if seq == 0 {
			if len(rows) != 0 {
				t.Fatal("index crossed a gap or rewrote an old page")
			}
			return
		}
		if len(rows) != 1 || rows[0].CausalRootSeq != 2 || rows[0].AcceptedSeq != seq || rows[0].EventID != "e-"+id || rows[0].ExecID != "run" {
			t.Fatalf("incorrect input index for %s", id)
		}
	}
	page(0, plain)
	page(2, input("gap", false))
	page(1, input("first", false))
	page(1, input("stale", false))
	page(0, plain)
	check("first", 2, 2)
	if err := s.IndexAppend(joined, sid, 2, []*v1.Event{input("steer", true)}); err != nil {
		t.Fatal(err)
	}
	check("steer", 3, 3)
	check("gap", 3, 0)
	check("stale", 3, 0)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.HasSession(ctx, sid); err != nil || ok {
		t.Fatalf("index survived rollback: %v", err)
	}
}
