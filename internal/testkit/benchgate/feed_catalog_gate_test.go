package benchgate_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func textBlocks(s string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: s}}}}
}

type gateCountingDeletions struct {
	lifecycle.Deletions
	gets atomic.Int64
}

func (d *gateCountingDeletions) Get(ctx context.Context, id string) (*lifecycle.Tombstone, error) {
	d.gets.Add(1)
	return d.Deletions.Get(ctx, id)
}

type gateBufferedLive struct {
	deltas chan live.Delta
}

func (b gateBufferedLive) Publish(live.Delta) {}
func (b gateBufferedLive) Subscribe(string) (<-chan live.Delta, func()) {
	return b.deltas, func() {}
}

type gateFeedSink struct {
	delta func(live.Delta) error
	event func(*v1.Event) error
}

func (s gateFeedSink) Event(e *v1.Event) error  { return s.event(e) }
func (s gateFeedSink) Delta(d live.Delta) error { return s.delta(d) }
func (s gateFeedSink) Ping() error              { return nil }
func (s gateFeedSink) Flush() error             { return nil }

type gateEchoCap struct{}

func (gateEchoCap) Spec() capability.Spec {
	return capability.Spec{
		Name:        "local_echo",
		Description: "echo gate tool",
		ReadOnly:    true,
		Risk:        v1.Risk_RISK_LOW,
	}
}

func (gateEchoCap) Invoke(_ context.Context, _ capability.Invocation) ([]*v1.ContentBlock, error) {
	return textBlocks("pong"), nil
}

func TestFeedAndCatalogBenchGates(t *testing.T) {
	if os.Getenv("YANSHI_BENCH_GATE") != "1" {
		t.Skip("set YANSHI_BENCH_GATE=1 (make bench-gate) to enforce benchmark regression gate")
	}
	t.Run("StreamingFeedCheckCeiling", checkStreamingCheckCeiling)
	t.Run("CatalogToolEffectRTTGate", checkCatalogToolEffectRTTGate)
}

// 1. 验证客户端推送流在可信 Watch 下 200 增量仅触发 <= 3 次权威检查，防止退回逐 Token 查库风暴。
func checkStreamingCheckCeiling(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))

	dels := memstore.New(memstore.Options{}).CoreStores().Deletions
	counted := &gateCountingDeletions{Deletions: dels}
	const sid = "ses_v1_000_000_feed"
	bus := gateBufferedLive{deltas: make(chan live.Delta, 256)}
	for range 200 {
		bus.deltas <- live.Delta{SessionID: sid, ExecID: "ex1", ExecEpoch: 1, Text: "x"}
	}
	bus.deltas <- live.Delta{SessionID: sid, ExecID: "ex1", ExecEpoch: 1, Text: "stop"}
	var dirty atomic.Bool
	sent := 0
	src := feed.Source{
		Log:       memstore.New(memstore.Options{}).CoreStores().Log,
		Live:      bus,
		Deletions: counted,
		Clock:     clk,
		WatchAuthority: func(context.Context, string, string) policy.AuthorityWatch {
			return policy.AuthorityWatch{
				Poll:    func() bool { return dirty.Load() },
				Stop:    func() {},
				Trusted: true,
			}
		},
	}
	st := &session.State{SessionID: sid, Created: &v1.SessionCreated{BusinessLine: "biz", EndUser: "u1"}}
	err := src.Stream(ctx, st, 0, gateFeedSink{
		event: func(*v1.Event) error { return nil },
		delta: func(live.Delta) error {
			sent++
			if sent == 200 {
				if _, err := dels.Mark(ctx, &lifecycle.Tombstone{SessionID: sid, BusinessLine: "biz", Reason: "user", RequestedAt: clk.Now()}); err != nil {
					return err
				}
				dirty.Store(true)
			}
			return nil
		},
	})
	if !errors.Is(err, feed.ErrDeleted) || sent != 200 {
		t.Fatalf("feed.Stream = %v (sent=%d), want ErrDeleted after 200 deltas", err, sent)
	}
	if got := counted.gets.Load(); got > 3 {
		t.Fatalf("feed streaming deletion checks over 200 deltas = %d, want <= 3", got)
	}
}

// 2. 工具调用（Capability Intent -> DispatchEffectWithState -> 本地执行 -> RecordEffectEvidence）PostgreSQL RTT 门禁。
func checkCatalogToolEffectRTTGate(t *testing.T) {
	if os.Getenv("YANSHI_TEST_PG") == "" {
		t.Fatal("YANSHI_TEST_PG is required when YANSHI_BENCH_GATE=1")
	}
	ctx := t.Context()
	origPool, notifier := pgtest.Fresh(t)
	deadline := time.Now().Add(5 * time.Second)
	for !notifier.Ready() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !notifier.Ready() {
		t.Fatal("pg notifier not ready")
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
	var decideCalls atomic.Int32
	mux := http.NewServeMux()
	mux.Handle("POST /negotiate", prof.HTTPHandler())
	mux.HandleFunc("POST /decide", func(w http.ResponseWriter, r *http.Request) {
		var req v1.DecideRequest
		if err := protojson.Unmarshal(mustReadAll(t, r), &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		n := decideCalls.Add(1)
		prop := &v1.Proposal{
			ProposalId:       "tool-gate-prop-" + req.GetExecId(),
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		}
		if n == 1 {
			capVersion := "1"
			for _, c := range req.GetCapabilities() {
				if c.GetCapabilityId() == "local_echo" {
					capVersion = c.GetCapabilityVersion()
					break
				}
			}
			params := []byte(`{"q":"ping"}`)
			hash, err := jcs.ParamsSHA256(params)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			prop.ProposalId += "-call"
			prop.Control = &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS}
			prop.Intents = []*v1.EffectIntent{{
				IntentId:          "call-1",
				Kind:              v1.EffectKind_EFFECT_KIND_CAPABILITY,
				CapabilityId:      "local_echo",
				CapabilityVersion: capVersion,
				Recipient:         "local",
				Resource:          "local://echo",
				ParamsJson:        params,
				SafetyProjection: &v1.SafetyProjection{
					Recipient:     "local",
					PayloadSha256: hash,
					Texts:         []string{"ping"},
				},
			}}
		} else {
			prop.ProposalId += "-done"
			prop.Control = &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}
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
		ID:           "tool-agent",
		Version:      "1",
		Capabilities: []string{"local_echo"},
		Decider:      target.DeciderEndpoint{URL: "http://v1.decider.test", GuaranteeTier: decider.TierL0Mediated},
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
		Local:      []capability.Capability{gateEchoCap{}},
	})
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "tool-agent"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := core.Service.Submit(ctx, sid, textBlocks("run echo")); err != nil {
		t.Fatal(err)
	}
	evCh := notifier.Channel(pg.TopicEvents, sid)
	listenDeadline := time.Now().Add(5 * time.Second)
	for !notifier.Listening(evCh) && time.Now().Before(listenDeadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if !notifier.Listening(evCh) {
		t.Fatalf("notifier did not listen on %q", evCh)
	}
	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
	counter.reset()
	for i := range 6 {
		did, err := w.Step(ctx)
		if err != nil {
			t.Fatalf("tool step %d: %v", i+1, err)
		}
		if !did {
			break
		}
	}
	if decideCalls.Load() != 2 {
		t.Fatalf("decide calls = %d, want 2", decideCalls.Load())
	}
	got := counter.get()
	const maxToolTurnRTTs = 50
	t.Logf("RTT gate catalog_tool_full_turn = %d (ceiling <= %d)", got, maxToolTurnRTTs)
	if got > maxToolTurnRTTs {
		t.Fatalf("RTT gate catalog_tool_full_turn used %d Postgres RTTs, want <= %d", got, maxToolTurnRTTs)
	}
}
