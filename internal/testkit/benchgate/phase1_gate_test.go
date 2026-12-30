package benchgate_test

import (
	"context"
	"encoding/json"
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
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type gateStreamProvider struct{ chunks int }

func (p gateStreamProvider) Generate(_ context.Context, _ *model.Request, onDelta func(model.Delta)) (*model.Response, error) {
	for range p.chunks {
		if onDelta != nil {
			onDelta(model.Delta{Text: "x"})
		}
	}
	return &model.Response{Content: model.TextBlocks("done")}, nil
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
	event func(*v2.Event) error
}

func (s gateFeedSink) Event(e *v2.Event) error     { return s.event(e) }
func (s gateFeedSink) Delta(d live.Delta) error    { return s.delta(d) }
func (s gateFeedSink) Presence(*v2.Presence) error { return nil }
func (s gateFeedSink) Ping() error                 { return nil }
func (s gateFeedSink) Flush() error                { return nil }

type gateEchoCap struct{}

func (gateEchoCap) Spec() capability.Spec {
	return capability.Spec{
		Name:        "local_echo",
		Description: "echo gate tool",
		ReadOnly:    true,
		Risk:        v2.Risk_RISK_LOW,
	}
}

func (gateEchoCap) Invoke(_ context.Context, _ capability.Invocation) ([]*v2.ContentBlock, error) {
	return model.TextBlocks("pong"), nil
}

func TestPhase1BenchGates(t *testing.T) {
	if os.Getenv("YANSHI_BENCH_GATE") != "1" {
		t.Skip("set YANSHI_BENCH_GATE=1 (make bench-gate) to enforce benchmark regression gate")
	}
	t.Run("StreamingModelGatewayAndFeedCheckCeiling", checkStreamingCheckCeiling)
	t.Run("MultiShardEightShardClaimGate", checkMultiShardClaimGate)
	t.Run("CatalogToolEffectRTTGate", checkCatalogToolEffectRTTGate)
}

// 1. 验证流式模型网关与客户端推送流在可信 Watch 下 200 增量仅触发 <= 3 次权威检查，防止退回逐 Token 查库风暴。
func checkStreamingCheckCeiling(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))

	// 1a. modelgw.Gateway.Generate
	var modelChecks atomic.Int64
	gw := &modelgw.Gateway{
		Clock: clk,
		Model: gateStreamProvider{chunks: 200},
	}
	var deltas int
	if _, err := gw.Generate(ctx, modelgw.Admission{
		Scope: usage.Scope{
			BusinessLine: "biz",
			EndUser:      "u1",
			SessionID:    "ses_v1_000_000_gw",
		},
		TargetID:      "t1",
		AllowedModels: []string{"m"},
		Reauthorize: func(context.Context) error {
			modelChecks.Add(1)
			return nil
		},
		WatchDelta: func(context.Context) policy.AuthorityWatch {
			return policy.AuthorityWatch{Poll: func() bool { return false }, Stop: func() {}, Trusted: true}
		},
	}, &model.Request{
		Model:    "m",
		Messages: []model.Message{{Role: model.RoleUser, Content: model.TextBlocks("hi")}},
	}, func(model.Delta) {
		deltas++
	}); err != nil {
		t.Fatalf("Gateway.Generate: %v", err)
	}
	if deltas != 200 || modelChecks.Load() > 3 {
		t.Fatalf("modelgw streaming: deltas=%d checks=%d, want deltas=200 checks<=3", deltas, modelChecks.Load())
	}

	// 1b. feed.Source.Stream
	dels := lifecycle.NewMemDeletions()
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
		Log:       memlog.New(),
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
	st := &session.State{SessionID: sid, Created: &v2.SessionCreated{BusinessLine: "biz", EndUser: "u1"}}
	err := src.Stream(ctx, st, 0, gateFeedSink{
		event: func(*v2.Event) error { return nil },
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

// 2. 8 分片拓扑（896 条 fenced + 128 条 active 槽位）下，pgqueue.Claim 不得触发 slot_fences 顺序扫描且保持低延迟。
func checkMultiShardClaimGate(t *testing.T) {
	if os.Getenv("YANSHI_TEST_PG") == "" {
		t.Skip("YANSHI_TEST_PG not set")
	}
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))

	// 构建 8 分片路由表，分片 0 仅持有 0..127（128 个活跃槽位，其余 896 个为 fenced）。
	ranges := make([]shard.Range, 8)
	shards := make([]int, 8)
	for i := range 8 {
		shards[i] = i
		ranges[i] = shard.Range{First: i * 128, Last: (i+1)*128 - 1, Shard: i}
	}
	table, err := shard.NewTable(shard.Config{Shards: shards, Ranges: ranges})
	if err != nil {
		t.Fatal(err)
	}
	loc, err := shard.NewLocator(table, "bench-8-shard")
	if err != nil {
		t.Fatal(err)
	}
	if err := pg.BindShardSlots(ctx, pool, loc, 0); err != nil {
		t.Fatal(err)
	}
	q := pgqueue.New(pool, clk, pgqueue.Sessions)
	if _, err := pool.Exec(ctx, `
		INSERT INTO work_items (session_id, leased, holder, token, lease_expires, ord, business_line, priority, ready_at)
		SELECT 'ses_v1_000_000_leased' || i, true, 'w', i, $1, nextval('work_seq'), 'bench', 2, $2
		FROM generate_series(1, 2500) i`, clk.Now().Add(time.Hour), clk.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO work_items (session_id, leased, parked_until, ord, business_line, priority, ready_at)
		SELECT 'ses_v1_000_000_parked' || i, false, $1, nextval('work_seq'), 'bench', 2, $2
		FROM generate_series(1, 2500) i`, clk.Now().Add(time.Hour), clk.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ANALYZE work_items; ANALYZE slot_fences`); err != nil {
		t.Fatal(err)
	}
	const readySID = "ses_v1_000_000_shard0ready"
	if err := q.Enqueue(ctx, readySID, workqueue.Class{BusinessLine: "bench", Priority: workqueue.Interactive}); err != nil {
		t.Fatal(err)
	}

	// 验证 Claim 的执行计划使用 slot_fences 索引而非顺序扫描。
	var planJSON []byte
	if err := pool.QueryRow(ctx, `EXPLAIN (FORMAT JSON)
		WITH available AS (
			(SELECT session_id, business_line, priority, ord FROM work_items
			 WHERE NOT leased AND parked_until IS NULL AND priority >= 0
			 ORDER BY priority DESC, ord)
			UNION ALL
			(SELECT session_id, business_line, priority, ord FROM work_items
			 WHERE NOT leased AND parked_until IS NOT NULL AND parked_until <= $1 AND priority >= 0
			 ORDER BY priority DESC, ord)
			UNION ALL
			(SELECT session_id, business_line, priority, ord FROM work_items
			 WHERE leased AND lease_expires <= $1 AND priority >= 0
			 ORDER BY priority DESC, ord)
			ORDER BY priority DESC, ord OFFSET 0
		), candidates AS (
			SELECT * FROM available
			WHERE (coalesce(array_length($2::text[], 1), 0) = 0 OR business_line = ANY ($2))
			  AND ($3::text = '' OR session_id = $3)
			  AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_session_slot(session_id) AND f.state <> '')
		)
		SELECT session_id FROM candidates ORDER BY priority DESC, ord LIMIT 1`,
		clk.Now(), []string(nil), "").Scan(&planJSON); err != nil {
		t.Fatal(err)
	}
	if hasSeqScanOn(t, planJSON, "slot_fences") {
		t.Fatalf("multi-shard Claim plan performed Seq Scan on slot_fences:\n%s", string(planJSON))
	}

	start := time.Now()
	const claims = 20
	for range claims {
		lease, err := q.Claim(ctx, "gate-worker", time.Minute, workqueue.Pool{})
		if err != nil {
			t.Fatalf("multi-shard Claim failed: %v", err)
		}
		if err := q.Release(ctx, lease, true); err != nil {
			t.Fatal(err)
		}
		if err := q.Enqueue(ctx, readySID, workqueue.Class{BusinessLine: "bench", Priority: workqueue.Interactive}); err != nil {
			t.Fatal(err)
		}
	}
	avg := time.Since(start) / claims
	t.Logf("avg 8-shard (896 fenced) Claim+Release+Enqueue latency: %v", avg)
	if avg >= 25*time.Millisecond {
		t.Fatalf("8-shard Claim latency %v >= 25ms regression ceiling", avg)
	}
}

func hasSeqScanOn(t *testing.T, planJSON []byte, relation string) bool {
	t.Helper()
	var parsed []map[string]any
	if err := json.Unmarshal(planJSON, &parsed); err != nil {
		t.Fatalf("parse EXPLAIN JSON: %v", err)
	}
	var walk func(node map[string]any) bool
	walk = func(node map[string]any) bool {
		if node["Node Type"] == "Seq Scan" && node["Relation Name"] == relation {
			return true
		}
		if sub, ok := node["Plans"].([]any); ok {
			for _, item := range sub {
				if m, ok := item.(map[string]any); ok && walk(m) {
					return true
				}
			}
		}
		return false
	}
	for _, root := range parsed {
		if p, ok := root["Plan"].(map[string]any); ok && walk(p) {
			return true
		}
	}
	return false
}

// 3. 工具调用（Capability Intent -> DispatchEffectWithState -> 本地执行 -> RecordEffectEvidence）PostgreSQL RTT 门禁。
func checkCatalogToolEffectRTTGate(t *testing.T) {
	if os.Getenv("YANSHI_TEST_PG") == "" {
		t.Skip("YANSHI_TEST_PG not set")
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
		var req v2.DecideRequest
		if err := protojson.Unmarshal(mustReadAll(t, r), &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		n := decideCalls.Add(1)
		prop := &v2.Proposal{
			ProposalId:       "tool-gate-prop-" + req.GetExecId(),
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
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
			prop.Control = &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS}
			prop.Intents = []*v2.EffectIntent{{
				IntentId:          "call-1",
				Kind:              v2.EffectKind_EFFECT_KIND_CAPABILITY,
				CapabilityId:      "local_echo",
				CapabilityVersion: capVersion,
				Recipient:         "local",
				Resource:          "local://echo",
				ParamsJson:        params,
				SafetyProjection: &v2.SafetyProjection{
					Recipient:     "local",
					PayloadSha256: hash,
					Texts:         []string{"ping"},
				},
			}}
		} else {
			prop.ProposalId += "-done"
			prop.Control = &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}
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
		Local:      []capability.Capability{gateEchoCap{}},
	})
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "tool-agent"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := core.Service.Submit(ctx, sid, model.TextBlocks("run echo")); err != nil {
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
