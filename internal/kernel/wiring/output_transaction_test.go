package wiring_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// 账本先于事件更新。故意用旧序号追加，验证两种存储都能回滚派发、载荷清理和回执。
func TestOutputAppendRollback(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			var stores wiring.Stores
			if backend == "postgres" {
				pool, n := pgtest.Fresh(t)
				stores = pgwiring.Postgres(pool, n, clk)
			} else {
				stores = wiring.Memory(clk)
			}
			gen := ids.Sequential("tx")
			sid, err := gen.Session("user")
			if err != nil {
				t.Fatal(err)
			}
			key, err := effect.NewKey(gen, sid)
			if err != nil {
				t.Fatal(err)
			}
			_, err = stores.Log.Append(ctx, lifecycle.SessionOnly(sid), 0, nil, &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "user"}}})
			if err != nil {
				t.Fatal(err)
			}
			_, err = stores.Effects.Create(ctx, effect.Effect{
				Key: key, ExecID: "exec", AdapterID: effect.OutputAdapterID, CapabilityID: "output", CapabilityVersion: "1",
				Recipient: "user", Resource: "reply", DispatchStage: effect.Ready, ReconcileUntil: clk.Now().Add(time.Hour),
				ParamsSHA256: strings.Repeat("a", 64), ProjectionSHA256: strings.Repeat("b", 64), ParamsJSON: "{}", SafetyProjectionProto: "projection",
			})
			if err != nil {
				t.Fatal(err)
			}
			before, err := stores.Effects.Get(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			tx := stores.BuildSessionTx()
			commit := func(seq uint64) error {
				now := clk.Now().UTC().Truncate(time.Microsecond)
				sent, rcpt, err := effect.ApplyCompleteOutput(before, effect.VerifiedApproval{}, "receipt", now)
				if err != nil {
					return err
				}
				_, err = tx.Transact(ctx, lifecycle.Scope{SessionID: sid}, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
					return storage.SessionCommit{
						ExpectedSeq: seq,
						Effects: []storage.EffectMutation{{
							EffectID: key.EffectID,
							FastCAS: &storage.EffectFastCAS{
								Expected:  before,
								Updated:   sent,
								ReceiptID: "receipt",
								Receipt:   rcpt,
								Now:       now,
							},
						}},
						Events: []*v1.Event{{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
							EffectId: key.EffectID, Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
							Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{}},
						}}}},
					}, nil
				})
				return err
			}
			if err := commit(0); !errors.Is(err, eventlog.ErrConflict) {
				t.Fatalf("stale append: %v", err)
			}
			if got, err := stores.Effects.Get(ctx, key); err != nil || got != before {
				t.Fatalf("rollback changed output: %v", err)
			}
			// 同一回执必须可以再次插入，否则第一次写入留下了孤立回执。
			if err := commit(1); err != nil {
				t.Fatal(err)
			}
			got, err := stores.Effects.Get(ctx, key)
			if err != nil || got.OutcomeKnowledge != effect.Succeeded || got.DeliveryNo != 1 {
				t.Fatalf("retry failed: %v", err)
			}
			events, err := stores.Log.Read(ctx, sid, 1, 0)
			if err != nil || len(events) != 1 || events[0].GetEffectDispatched().GetEffectId() != key.EffectID {
				t.Fatalf("output events=%d err=%v", len(events), err)
			}
		})
	}
}
