package benchgate_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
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
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type rttCounter struct {
	mu    sync.Mutex
	count int
}

func (c *rttCounter) reset() {
	c.mu.Lock()
	c.count = 0
	c.mu.Unlock()
}

func (c *rttCounter) get() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.count
}

func (c *rttCounter) inc() {
	c.mu.Lock()
	c.count++
	c.mu.Unlock()
}

func (c *rttCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	c.inc()
	return ctx
}

func (c *rttCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (c *rttCounter) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	c.inc()
	return ctx
}

func (c *rttCounter) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}

func (c *rttCounter) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

func checkWorkerTurnRTTBudget(t *testing.T) {
	t.Helper()
	if os.Getenv("YANSHI_TEST_PG") == "" {
		return
	}
	checkCase := func(name string, maxRTTs int, withOutput bool) {
		ctx := t.Context()
		origPool, notifier := pgtest.Fresh(t)
		deadline := time.Now().Add(5 * time.Second)
		for !notifier.Ready() && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if !notifier.Ready() {
			t.Fatalf("%s: pg notifier not ready", name)
		}
		counter := &rttCounter{}
		cfg := origPool.Config()
		cfg.ConnConfig.Tracer = counter
		tracedPool, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(tracedPool.Close)
		if err := tracedPool.Ping(ctx); err != nil {
			t.Fatal(err)
		}
		clk := clock.Real{}
		prof := decider.StandardProfile(decider.TierL0Mediated)
		mux := http.NewServeMux()
		mux.Handle("POST /negotiate", prof.HTTPHandler())
		mux.HandleFunc("POST /decide", func(w http.ResponseWriter, r *http.Request) {
			var req v2.DecideRequest
			if err := protojson.Unmarshal(mustReadAll(t, r), &req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			prop := &v2.Proposal{
				ProposalId:       "gate-prop-" + req.GetExecId(),
				ExecId:           req.GetExecId(),
				ExecEpoch:        req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(),
				ConsumedSeq:      req.GetFactsThrough(),
				Barrier:          v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control:          &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
			}
			if withOutput {
				params := []byte(`{"text":"hello gate"}`)
				hash, err := jcs.ParamsSHA256(params)
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				prop.Intents = []*v2.EffectIntent{{
					IntentId:          "reply-1",
					Kind:              v2.EffectKind_EFFECT_KIND_OUTPUT,
					CapabilityId:      "output",
					CapabilityVersion: "v1",
					Recipient:         "user",
					Resource:          "output://user/reply-1",
					ParamsJson:        params,
					SafetyProjection: &v2.SafetyProjection{
						Recipient:     "user",
						PayloadSha256: hash,
						Texts:         []string{"hello gate"},
					},
				}}
			}
			raw, err := protojson.Marshal(prop)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(raw)
		})
		hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			return rec.Result(), nil
		})}
		targets, err := target.NewRegistry(&target.Target{
			BusinessLine: "biz",
			ID:           "companion",
			Version:      "1",
			Decider:      target.DeciderEndpoint{URL: "http://v2.decider.test", GuaranteeTier: decider.TierL0Mediated},
		})
		if err != nil {
			t.Fatal(err)
		}
		core := wiring.New(pgwiring.Postgres(tracedPool, notifier, clk), wiring.Options{
			Clock:      clk,
			IDs:        ids.Sequential,
			Targets:    targets,
			Blobs:      artifact.NewMemBlobs(),
			HTTPClient: hc,
		})
		sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := core.Service.Submit(ctx, sid, model.TextBlocks("hello")); err != nil {
			t.Fatal(err)
		}
		evCh := notifier.Channel(pg.TopicEvents, sid)
		listenDeadline := time.Now().Add(5 * time.Second)
		for !notifier.Listening(evCh) && time.Now().Before(listenDeadline) {
			time.Sleep(2 * time.Millisecond)
		}
		if !notifier.Listening(evCh) {
			t.Fatalf("%s: notifier did not listen on %q", name, evCh)
		}
		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		counter.reset()
		for i := range 3 {
			did, err := w.Step(ctx)
			if err != nil || !did {
				t.Fatalf("%s step %d: did=%v err=%v", name, i+1, did, err)
			}
		}
		got := counter.get()
		t.Logf("RTT gate %s = %d (ceiling <= %d)", name, got, maxRTTs)
		if got > maxRTTs {
			t.Fatalf("RTT gate %s used %d Postgres RTTs, want <= %d", name, got, maxRTTs)
		}
	}
	checkCase("pure_proposal", 10, false)
	checkCase("output_proposal", 16, true)
}
