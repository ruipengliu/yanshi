package outbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/outboxtest"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func stores(s storage.CoreStores) outboxtest.Stores {
	return outboxtest.Stores{Log: s.Log, SessionTx: s.SessionTx, Queue: s.Queue, Deletions: s.Deletions, Outbox: s.Outbox}
}

func appendOutboxEvents(ctx context.Context, tx storage.SessionTx, sid string, seq uint64, env []outbox.Envelope, events ...*v1.Event) error {
	_, err := tx.Transact(ctx, lifecycle.SessionOnly(sid), func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{ExpectedSeq: seq, Events: events, Outbox: env}, nil
	})
	return err
}

func TestMemoryConformance(t *testing.T) {
	outboxtest.Run(t, func(t *testing.T) outboxtest.Stores { return stores(wiring.Memory(clock.Real{})) })
}

func TestPostgresConformance(t *testing.T) {
	outboxtest.Run(t, func(t *testing.T) outboxtest.Stores {
		pool, notifier := pgtest.Fresh(t)
		return stores(pgwiring.Postgres(pool, notifier, clock.Real{}))
	})
}

func TestSessionDataRegistersOutbox(t *testing.T) {
	s := wiring.Memory(clock.Real{})
	for _, holder := range wiring.SessionData(s, &artifact.Service{}) {
		if holder.Name == "outbox" {
			if err := holder.DeleteSession(context.Background(), "s"); err != nil {
				t.Fatal(err)
			}
			return
		}
	}
	t.Fatal("outbox missing from SessionData")
}

func TestMemoryStreamConformance(t *testing.T) {
	outboxtest.RunStream(t, func(t *testing.T) outboxtest.Stores { return stores(wiring.Memory(clock.Real{})) })
}

func TestPostgresStreamConformance(t *testing.T) {
	outboxtest.RunStream(t, func(t *testing.T) outboxtest.Stores {
		pool, notifier := pgtest.Fresh(t)
		return stores(pgwiring.Postgres(pool, notifier, clock.Real{}))
	})
}

// 其他测试包未结束的事务会压住集群级 xmin（make check 中 plugpull 偶发"删除通知超出保留期"）：
// 早于删除信封的事务在记检查点时仍未结束，检查点就不覆盖该信封，到期后也不清理。测试须等水位越过再记检查点。
func TestPostgresDeletionRetentionWithEarlierTransaction(t *testing.T) {
	ctx := context.Background()
	pool, notifier := pgtest.Fresh(t)
	s := stores(pgwiring.Postgres(pool, notifier, clock.Real{}))
	now := time.Unix(1000, 0)
	sid := "ses_v1_000_000_s"
	holdEarlierTransaction(t, time.Second)
	// 删除信封随墓碑写入；与 plugpull 一样不等它可读就记检查点。
	if _, err := s.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: sid, BusinessLine: "bl", Reason: "service", RequestedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := s.Outbox.DeleteSession(ctx, sid); err != nil {
		t.Fatal(err)
	}
	pgtest.AwaitXminHorizon(t, pool)
	for _, at := range []time.Time{now, now.Add(outbox.Retention)} {
		if err := s.Outbox.Maintain(ctx, clock.NewFake(at).Now, 1); err != nil {
			t.Fatal(err)
		}
	}
	if rows, err := s.Outbox.List(ctx, "bl"); err != nil || len(rows) != 0 {
		t.Fatalf("到期的删除信封未清理：%d 条，%v", len(rows), err)
	}
}

// holdEarlierTransaction 在另一个连接上持有已分配事务 ID 的事务，d 之后结束。
func holdEarlierTransaction(t *testing.T, d time.Duration) {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "SELECT pg_current_xact_id()"); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		time.Sleep(d)
		_ = tx.Rollback(ctx)
		_ = conn.Close(ctx)
	}()
	t.Cleanup(func() { <-done })
}

func TestDefaultCursorDeterminism(t *testing.T) {
	state := outbox.StreamState{Epoch: "test-epoch", Key: []byte("test-key")}
	want := outbox.Position{Watermark: 42, Ordinal: 7}
	base, err := (outbox.Request{BusinessLine: "bl"}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	cursor := state.Encode(base, want)
	req, err := (outbox.Request{BusinessLine: "bl", After: cursor}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	got, err := state.Start(req)
	if err != nil || got != want {
		t.Fatalf("resume default cursor = %+v, %v", got, err)
	}
	if state.Encode(req, want) != cursor {
		t.Fatal("default cursor changed")
	}
	changed, err := (outbox.Request{BusinessLine: "bl", After: cursor, Kinds: []outbox.Kind{outbox.ExecutionCompleted}}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = state.Start(changed); !errors.Is(err, outbox.ErrFilter) {
		t.Fatalf("expected ErrFilter on changed kinds, got %v", err)
	}
}

func TestEffectEnvelopes(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			s := wiring.Memory(clock.Real{})
			if backend == "postgres" {
				pool, notifier := pgtest.Fresh(t)
				s = pgwiring.Postgres(pool, notifier, clock.Real{})
			}
			ctx := t.Context()
			const sid = "session"
			kinds := []outbox.Kind{outbox.EffectUnknown, outbox.EffectReconciled, outbox.EffectReconciledAfterClose, outbox.InteractionPending}
			run := outbox.Envelope{EnvelopeID: outbox.ID(sid, 1, outbox.ExecutionCompleted), Kind: outbox.ExecutionCompleted, SessionID: sid,
				Seq: 1, BusinessLine: "bl", EndUser: "user"}
			if err := appendOutboxEvents(ctx, s.SessionTx, sid, 0, []outbox.Envelope{run}, &v1.Event{Payload: &v1.Event_ProposalAccepted{
				ProposalAccepted: &v1.ProposalAccepted{ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
			}}); err != nil {
				t.Fatal(err)
			}
			for i, k := range kinds {
				seq := uint64(i + 2)
				env := outbox.Envelope{EnvelopeID: outbox.ID(sid, seq, k), Kind: k, SessionID: sid,
					Seq: seq, BusinessLine: "bl", EndUser: "user", EffectID: "effect"}
				if err := appendOutboxEvents(ctx, s.SessionTx, sid, seq-1, []outbox.Envelope{env}, &v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{
					EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{EffectId: "effect"},
				}}); err != nil {
					t.Fatal(err)
				}
			}
			for _, test := range []struct{ selection, want []outbox.Kind }{
				{nil, []outbox.Kind{outbox.ExecutionCompleted}},
				{kinds, kinds},
				{[]outbox.Kind{outbox.EffectReconciledAfterClose}, []outbox.Kind{outbox.EffectReconciledAfterClose}},
				{[]outbox.Kind{outbox.InteractionPending}, []outbox.Kind{outbox.InteractionPending}},
			} {
				page := outboxtest.Published(t, s.Outbox, outbox.Request{BusinessLine: "bl", Kinds: test.selection}, len(test.want))
				var got []outbox.Kind
				for _, e := range page.Events {
					got = append(got, e.Kind)
				}
				if !slices.Equal(got, test.want) {
					t.Fatalf("stream kinds = %v, want %v", got, test.want)
				}
			}
		})
	}
}

func TestOutputEnvelopes(t *testing.T) {
	const sid = "ses_v1_000_000_out"
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			s := wiring.Memory(clock.Real{})
			if backend == "postgres" {
				pool, notifier := pgtest.Fresh(t)
				s = pgwiring.Postgres(pool, notifier, clock.Real{})
			}
			ctx := t.Context()
			run := outbox.Envelope{
				EnvelopeID: outbox.ID(sid, 1, outbox.ExecutionCompleted), Kind: outbox.ExecutionCompleted,
				SessionID: sid, Seq: 1, BusinessLine: "bl", EndUser: "user", ExecID: "run-1",
			}
			delivered := outbox.Envelope{
				EnvelopeID: outbox.ID(sid, 2, outbox.OutputDelivered), Kind: outbox.OutputDelivered,
				SessionID: sid, Seq: 2, BusinessLine: "bl", EndUser: "user",
				ExecID: "run-1", ProposalID: "prop-1", EffectID: "eff-1",
			}
			blockedModeration := outbox.Envelope{
				EnvelopeID: outbox.ID(sid, 3, outbox.OutputBlocked), Kind: outbox.OutputBlocked,
				SessionID: sid, Seq: 3, BusinessLine: "bl", EndUser: "user",
				ExecID: "run-2", ProposalID: "prop-2", EffectID: "eff-2", Reason: "moderation_blocked",
			}
			blockedBarrier := outbox.Envelope{
				EnvelopeID: outbox.ID(sid, 4, outbox.OutputBlocked), Kind: outbox.OutputBlocked,
				SessionID: sid, Seq: 4, BusinessLine: "bl", EndUser: "user",
				ExecID: "run-3", Reason: "barrier_exhausted",
			}
			if err := appendOutboxEvents(ctx, s.SessionTx, sid, 0, []outbox.Envelope{run}, &v1.Event{Payload: &v1.Event_ProposalAccepted{
				ProposalAccepted: &v1.ProposalAccepted{ExecId: "run-1", ExecEpoch: 1, ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
			}}); err != nil {
				t.Fatal(err)
			}
			if err := appendOutboxEvents(ctx, s.SessionTx, sid, 1, []outbox.Envelope{delivered}, &v1.Event{Payload: &v1.Event_EffectDispatched{
				EffectDispatched: &v1.EffectDispatched{
					EffectId: "eff-1", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
					Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: "run-1", ProposalId: "prop-1", ParamsJson: []byte(`{"text":"hi"}`)}},
				},
			}}); err != nil {
				t.Fatal(err)
			}
			if err := appendOutboxEvents(ctx, s.SessionTx, sid, 2, []outbox.Envelope{blockedModeration}, &v1.Event{Payload: &v1.Event_EffectCancelRequested{
				EffectCancelRequested: &v1.EffectCancelRequested{EffectId: "eff-2", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ExecId: "run-2", ExecEpoch: 1, ProposalId: "prop-2", Reason: "moderation_blocked"},
			}}); err != nil {
				t.Fatal(err)
			}
			if err := appendOutboxEvents(ctx, s.SessionTx, sid, 3, []outbox.Envelope{blockedBarrier}, &v1.Event{Payload: &v1.Event_ProposalAccepted{
				ProposalAccepted: &v1.ProposalAccepted{ExecId: "run-3", ExecEpoch: 1, ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL, FailureCode: "barrier_exhausted"},
			}}); err != nil {
				t.Fatal(err)
			}

			// 默认游标类型不得包含 output_delivered / output_blocked，保证历史游标向后兼容。
			defaultPage := outboxtest.Published(t, s.Outbox, outbox.Request{BusinessLine: "bl"}, 1)
			if len(defaultPage.Events) != 1 || defaultPage.Events[0].Kind != outbox.ExecutionCompleted {
				t.Fatalf("default stream = %+v", defaultPage.Events)
			}
			want := []outbox.Envelope{delivered, blockedModeration, blockedBarrier}
			gotPage := outboxtest.Published(t, s.Outbox, outbox.Request{
				BusinessLine: "bl",
				Kinds:        []outbox.Kind{outbox.OutputDelivered, outbox.OutputBlocked},
			}, len(want))
			if !slices.Equal(gotPage.Events, want) {
				t.Fatalf("output stream = %+v, want %+v", gotPage.Events, want)
			}
			listed, err := s.Outbox.List(ctx, "bl")
			if err != nil || !slices.Equal(listed, append([]outbox.Envelope{run}, want...)) {
				t.Fatalf("list = %+v, err=%v", listed, err)
			}
		})
	}

	invalid := []outbox.Envelope{
		{EnvelopeID: outbox.ID(sid, 1, outbox.OutputDelivered), BusinessLine: "bl", EndUser: "u", SessionID: sid, Seq: 1, Kind: outbox.OutputDelivered, ExecID: "r", EffectID: "e"},
		{EnvelopeID: outbox.ID(sid, 1, outbox.OutputDelivered), BusinessLine: "bl", EndUser: "u", SessionID: sid, Seq: 1, Kind: outbox.OutputDelivered, ExecID: "r", ProposalID: "p"},
		{EnvelopeID: outbox.ID(sid, 1, outbox.OutputDelivered), BusinessLine: "bl", EndUser: "u", SessionID: sid, Seq: 1, Kind: outbox.OutputDelivered, ExecID: "r", ProposalID: "p", EffectID: "e", Reason: "bad"},
		{EnvelopeID: outbox.ID(sid, 1, outbox.OutputBlocked), BusinessLine: "bl", EndUser: "u", SessionID: sid, Seq: 1, Kind: outbox.OutputBlocked, ExecID: "r"},
		{EnvelopeID: outbox.ID(sid, 0, outbox.ExecutionCompleted), BusinessLine: "bl", EndUser: "u", SessionID: sid, Seq: 0, Kind: outbox.ExecutionCompleted, ExecID: "r"},
		{EnvelopeID: outbox.ID(sid, 0, outbox.SessionDeleted), BusinessLine: "bl", SessionID: sid, Kind: outbox.SessionDeleted, Reason: "service", EffectID: "e"},
	}
	for i, env := range invalid {
		if err := outbox.Validate(env); err == nil {
			t.Fatalf("invalid case %d accepted: %+v", i, env)
		}
	}
}

func TestOutboxDefaultFilterContract(t *testing.T) {
	var contract struct{ DefaultKinds []outbox.Kind }
	raw, err := os.ReadFile("../../../testdata/outbox/contract.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatal(err)
	}
	req, err := (outbox.Request{BusinessLine: "bl"}).Normalize()
	if err != nil || len(contract.DefaultKinds) == 0 || !slices.Equal(req.Kinds, contract.DefaultKinds) {
		t.Fatalf("server defaults: %v, want %v, err=%v", req.Kinds, contract.DefaultKinds, err)
	}
}
