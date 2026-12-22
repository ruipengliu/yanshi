package pginputindex_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/inputindex/pginputindex"
	"yanshi/internal/pg"
	"yanshi/internal/pg/pgtest"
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
	s := pginputindex.Store{Pool: pool}
	start := timestamppb.New(time.Unix(1700000000, 0))
	end := timestamppb.New(start.AsTime().Add(time.Minute))
	if err := s.IndexAppend(t.Context(), sid, 0, []*v1.Event{{Id: "start", Time: start, Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "run", InputId: "in"}}}}); err != nil {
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
		{Time: start, Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{RunId: "run"}}},
		{Time: end, Payload: &v1.Event_ToolResult{ToolResult: &v1.ToolResult{RunId: "run", CallId: "tool"}}},
	}
	if err := s.IndexAppend(ctx, sid, 1, events); err != nil {
		t.Fatal(err)
	}
	if counter.roundTrips != 1 {
		t.Errorf("仅推进水位用了 %d 次数据库往返", counter.roundTrips)
	}
	st, err := s.State(ctx, sid)
	if err != nil || st.IndexedThroughSeq != 3 || st.CurrentRunID != "run" || st.CurrentRunSeq != 1 || !st.UpdatedAt.Equal(end.AsTime()) {
		t.Fatalf("事务内状态 %v, %v", st, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if st, err := s.State(t.Context(), sid); err != nil || st.IndexedThroughSeq != 1 || !st.UpdatedAt.Equal(start.AsTime()) {
		t.Fatalf("回滚后水位发生改变: %v, %v", st, err)
	}
}
