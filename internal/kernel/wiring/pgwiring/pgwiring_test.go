package pgwiring_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

type rttCounter struct {
	enabled atomic.Bool
	count   atomic.Int64
	ops     []string
}

func (c *rttCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if c.enabled.Load() {
		c.count.Add(1)
		sql := strings.TrimSpace(data.SQL)
		if len(sql) > 72 {
			sql = sql[:72]
		}
		c.ops = append(c.ops, "Q:"+strings.ReplaceAll(sql, "\n", " "))
	}
	return ctx
}

func (c *rttCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (c *rttCounter) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	if c.enabled.Load() {
		c.count.Add(1)
		c.ops = append(c.ops, "B:batch")
	}
	return ctx
}

func (c *rttCounter) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (c *rttCounter) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}

type deciderTransport struct{ handler http.Handler }

func (tr deciderTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	defer r.Body.Close()
	w := httptest.NewRecorder()
	tr.handler.ServeHTTP(w, r)
	return w.Result(), nil
}

func TestPostgresWorkerTurnRTTBudget(t *testing.T) {
	for _, tc := range []struct {
		name      string
		withOut   bool
		maxBudget int64
	}{
		{name: "pure_proposal", withOut: false, maxBudget: 10},
		{name: "output_proposal", withOut: true, maxBudget: 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			basePool, notifier := pgtest.Fresh(t)
			counter := &rttCounter{}
			cfg := basePool.Config().Copy()
			cfg.ConnConfig.Tracer = counter
			pool, err := pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pool.Close)

			clk := clock.NewFake(time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC))
			profile := decider.StandardProfile(decider.TierL0Mediated)
			mux := http.NewServeMux()
			mux.Handle("/negotiate", profile.HTTPHandler())
			mux.HandleFunc("/decide", func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				var req v1.DecideRequest
				if err := protojson.Unmarshal(body, &req); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				p := &v1.Proposal{
					ProposalId:  "prop-1",
					ExecId:      req.GetExecId(),
					ExecEpoch:   req.GetExecEpoch(),
					ConsumedSeq: req.GetFactsThrough(),
					Barrier:     v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
					Control:     &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
				}
				if tc.withOut {
					params := []byte(`{"text":"hello"}`)
					hash, err := jcs.ParamsSHA256(params)
					if err != nil {
						http.Error(w, err.Error(), http.StatusInternalServerError)
						return
					}
					p.Intents = []*v1.EffectIntent{{
						IntentId:          "out-1",
						Kind:              v1.EffectKind_EFFECT_KIND_OUTPUT,
						CapabilityId:      "output",
						CapabilityVersion: "v1",
						Recipient:         "end_user",
						Resource:          "output://end_user/out-1",
						ParamsJson:        params,
						SafetyProjection:  &v1.SafetyProjection{Recipient: "end_user", PayloadSha256: hash, Texts: []string{"hello"}},
					}}
				}
				raw, err := protojson.Marshal(p)
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				w.Header().Set("Content-Type", decider.ContentTypeNDJSON)
				_, _ = w.Write([]byte(`{"proposal":`))
				_, _ = w.Write(raw)
				_, _ = w.Write([]byte("}\n"))
			})

			reg, err := target.NewRegistry(&target.Target{
				BusinessLine: "bl", ID: "t1", Version: "1", Default: true,
				Decider: target.DeciderEndpoint{URL: "https://decider.invalid"},
			})
			if err != nil {
				t.Fatal(err)
			}
			stores := pgwiring.Postgres(pool, notifier, clk)
			k := wiring.New(stores, wiring.Options{
				Clock:      clk,
				IDs:        ids.Sequential,
				Targets:    reg,
				Blobs:      artifact.NewMemBlobs(),
				HTTPClient: &http.Client{Transport: deciderTransport{mux}},
			})
			sid, err := k.Service.Create(ctx, service.CreateRequest{
				BusinessLine: "bl", EndUser: "u1", TargetID: "t1",
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := k.Service.Submit(ctx, sid, []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "hi"}}}}); err != nil {
				t.Fatal(err)
			}

			w := runtime.New(k.WorkerConfig("w1", workqueue.Pool{}, nil))

			counter.enabled.Store(true)
			for step := range 3 {
				did, err := w.Step(ctx)
				if err != nil {
					t.Fatalf("step %d: %v", step+1, err)
				}
				if step < 2 && !did {
					t.Fatalf("step %d: did=false", step+1)
				}
			}
			counter.enabled.Store(false)

			rtts := counter.count.Load()
			t.Logf("%s 3-step PG RTTs = %d (budget <= %d)\n%s", tc.name, rtts, tc.maxBudget, strings.Join(counter.ops, "\n"))
			st, err := k.Store.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			if st.Active() != nil {
				t.Fatalf("%s execution still active: %+v", tc.name, st.Active())
			}
			if tc.withOut {
				events, err := stores.Log.Read(ctx, sid, 0, 100)
				if err != nil {
					t.Fatal(err)
				}
				foundOut := false
				for _, e := range events {
					if d := e.GetEffectDispatched(); d != nil && d.GetKind() == v1.EffectKind_EFFECT_KIND_OUTPUT {
						foundOut = true
					}
				}
				if !foundOut {
					t.Fatalf("output_proposal did not commit EffectDispatched(OUTPUT); events=%d", len(events))
				}
			}
			if rtts > tc.maxBudget {
				t.Fatalf("%s used %d PG RTTs, want <= %d:\n%s", tc.name, rtts, tc.maxBudget, strings.Join(counter.ops, "\n"))
			}
		})
	}
}
