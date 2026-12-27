package benchgate_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex/pginputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction/pginteraction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/live/peer"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

type countingRevocations struct {
	checks atomic.Int64
}

func (r *countingRevocations) CheckAuthoritative(context.Context, string, string, []summary.SourceVersion) (bool, string, error) {
	r.checks.Add(1)
	return false, "", nil
}

func BenchmarkAppendAndEnqueue(b *testing.B) {
	if os.Getenv("YANSHI_TEST_PG") == "" {
		b.Skip("YANSHI_TEST_PG not set")
	}
	ctx := b.Context()
	pool, notifier := pgtest.Fresh(b)
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	// 与生产装配一样，在同一事务里推进输入和交互索引，并唤醒队列。
	log := pglog.New(pool, notifier).WithInputIndex(pginputindex.Store{Pool: pool}).
		WithInteractionIndex(pginteraction.Store{Pool: pool})
	waking := log.Waking(pgqueue.New(pool, clk, pgqueue.Sessions).WithNotifier(notifier))
	class := workqueue.Class{BusinessLine: "bench", Priority: workqueue.Interactive}

	const sid = "ses_v1_000_000_bench"
	if _, err := log.Append(ctx, lifecycle.SessionOnly(sid), 0, nil, &v2.Event{
		Id:      "ev-0",
		Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "bench", EndUser: "u1", Target: &v2.TargetRef{TargetId: "t1", Version: "v1"}}},
	}); err != nil {
		b.Fatal(err)
	}
	seq := uint64(1)

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		ev := &v2.Event{
			Id:      fmt.Sprintf("ev-%d", i+1),
			Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: fmt.Sprintf("ex-%d", i+1), InputId: fmt.Sprintf("in-%d", i+1)}},
		}
		next, err := waking.AppendAndEnqueue(ctx, lifecycle.SessionOnly(sid), seq, workqueue.Wake{Class: class}, nil, ev)
		if err != nil || next != seq+1 {
			b.Fatalf("append-and-enqueue seq=%d: next=%d err=%v", seq, next, err)
		}
		seq = next
	}
}

func BenchmarkWorkQueueClaimInflight(b *testing.B) {
	if os.Getenv("YANSHI_TEST_PG") == "" {
		b.Skip("YANSHI_TEST_PG not set")
	}
	ctx := b.Context()
	pool, _ := pgtest.Fresh(b)
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	q := pgqueue.New(pool, clk, pgqueue.Sessions)
	if _, err := pool.Exec(ctx, `
		INSERT INTO work_items (session_id, leased, holder, token, lease_expires, ord, business_line, priority, ready_at)
		SELECT 'leased-' || i, true, 'w', i, $1, nextval('work_seq'), 'bench', 2, $2
		FROM generate_series(1, 2500) i`, clk.Now().Add(time.Hour), clk.Now()); err != nil {
		b.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO work_items (session_id, leased, parked_until, ord, business_line, priority, ready_at)
		SELECT 'parked-' || i, false, $1, nextval('work_seq'), 'bench', 2, $2
		FROM generate_series(1, 2500) i`, clk.Now().Add(time.Hour), clk.Now()); err != nil {
		b.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ANALYZE work_items`); err != nil {
		b.Fatal(err)
	}
	const readySID = "ses_v1_000_000_ready"
	if err := q.Enqueue(ctx, readySID, workqueue.Class{BusinessLine: "bench", Priority: workqueue.Interactive}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		lease, err := q.Claim(ctx, "bench-worker", time.Minute, workqueue.Pool{})
		if err != nil {
			b.Fatalf("Claim failed: %v", err)
		}
		if err := q.Release(ctx, lease, true); err != nil {
			b.Fatal(err)
		}
		if err := q.Enqueue(ctx, readySID, workqueue.Class{BusinessLine: "bench", Priority: workqueue.Interactive}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTaintAndProposalCheck(b *testing.B) {
	st := &session.State{
		SessionID: "ses_v1_000_000_dec",
		Seq:       2,
		Created:   &v2.SessionCreated{BusinessLine: "bench", EndUser: "u1", Target: &v2.TargetRef{TargetId: "t1", Version: "v1"}},
	}
	for i := range 128 {
		id := fmt.Sprintf("in-%04d", i)
		st.ContextFacts = append(st.ContextFacts,
			&v2.Event{
				Envelope: &v2.EventEnvelope{BusinessLine: "bench", Provenance: v2.Provenance_PROVENANCE_USER_DIRECT},
				Payload:  &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: id, InputId: id}},
			},
			&v2.Event{Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{ExecId: id}}},
		)
	}
	st.Executions = session.NewExecutionIndex(session.Execution{ExecID: "live", ExecEpoch: 1, Active: true, Status: session.ExecutionRunning, StateRev: 1})
	checkEv := &v2.Event{
		SessionId: st.SessionID,
		Seq:       st.Seq + 1,
		Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
			ExecId: "live", ExecEpoch: 1, ProposalId: "p", StateRev: 2, ConsumedSeq: st.Seq,
			ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE,
		}},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if len(st.SessionTaintContext().Sources) != 128 {
			b.Fatal("unexpected taint source count")
		}
		if err := st.Check(checkEv); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStreamDisclosureWatch(b *testing.B) {
	ctx := b.Context()
	revs := &countingRevocations{}
	eval := &policy.Evaluator{
		Revocations: revs,
		Clock:       clock.NewFake(time.Unix(100, 0)),
		WatchAuthority: func(context.Context, string, string) policy.AuthorityWatch {
			return policy.AuthorityWatch{
				Poll:    func() bool { return false },
				Stop:    func() {},
				Trusted: true,
			}
		},
	}
	req := policy.DisclosureRequest{
		Exit:         policy.ExitReplyArtifact,
		SessionID:    "ses_v1_000_000_watch",
		BusinessLine: "bench",
		EndUser:      "u1",
		Destination:  "u1",
		Local:        true,
		TaintContext: policy.TaintContext{
			Provenance: v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED,
			Labels:     []string{policy.UntrustedExternal},
			Sources:    []policy.SourceRef{{Kind: "doc", ID: "d1", BusinessLine: "bench", Epoch: 1}},
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		runStreamDisclosureChecks(ctx, eval, req, 200)
	}
}

func runStreamDisclosureChecks(ctx context.Context, eval *policy.Evaluator, req policy.DisclosureRequest, chunks int) {
	watch := eval.WatchStream(ctx, req)
	defer watch.Stop()
	// 首次校验拉取权威状态，后续推送未失效期间保持 O(1) 缓存命中。
	checked := false
	for range chunks {
		if !checked || !watch.Trusted || watch.Poll() {
			if _, err := eval.AuthorizeDisclosure(ctx, req); err != nil {
				panic(err)
			}
			checked = true
		}
	}
}

func BenchmarkLiveBusAndPeerMux(b *testing.B) {
	bus := live.NewMemBus()
	const sid = "ses_v1_000_000_live"
	ch, stop := bus.Subscribe(sid)
	defer stop()
	drainDone := make(chan struct{})
	go func() {
		defer close(drainDone)
		for range ch {
		}
	}()
	delta := live.Delta{SessionID: sid, ExecID: "r1", ExecEpoch: 1, Generation: 1, ChunkSeq: 1, Text: "x"}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		bus.Publish(delta)
	}
	b.StopTimer()
	stop()
	<-drainDone
}

// 校验简单提案时只应读当前执行。用大量已结束的执行放大复制历史映射的回归。
func TestProposalCheckAllocations(t *testing.T) {
	if os.Getenv("YANSHI_BENCH_GATE") != "1" {
		t.Skip("set YANSHI_BENCH_GATE=1 (make bench-gate)")
	}
	records := make([]session.Execution, 10001)
	records[0] = session.Execution{ExecID: "live", ExecEpoch: 1, Active: true, Status: session.ExecutionRunning}
	for i := range 10000 {
		records[i+1] = session.Execution{ExecID: fmt.Sprintf("done-%d", i), Status: session.ExecutionDone}
	}
	st := &session.State{SessionID: "s", Seq: 30001, Created: &v2.SessionCreated{BusinessLine: "bench"},
		Executions: session.NewExecutionIndex(records...)}
	ev := &v2.Event{SessionId: st.SessionID, Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
		ExecId: "live", ExecEpoch: 1, ProposalId: "p", StateRev: 1, ConsumedSeq: st.Seq,
		ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE,
	}}}
	allocs := testing.AllocsPerRun(100, func() {
		if err := st.Check(ev); err != nil {
			t.Fatal(err)
		}
	})
	if allocs > 2 || st.Executions.Get("live").StateRev != 0 {
		t.Fatalf("proposal check allocs=%.2f state_rev=%d, want <=2 and unchanged state", allocs, st.Executions.Get("live").StateRev)
	}
}

// TestBenchGate 校验核心热路径的结构性与零退化不变量。
// 需在非 -race 环境下设置 YANSHI_BENCH_GATE=1（make bench-gate），避免竞态插桩干扰分配计数。
func TestBenchGate(t *testing.T) {
	if os.Getenv("YANSHI_BENCH_GATE") != "1" {
		t.Skip("set YANSHI_BENCH_GATE=1 (make bench-gate) to enforce benchmark regression gate")
	}
	ctx := t.Context()

	// 1. MemBus.Publish 稳态零堆分配。
	bus := live.NewMemBus()
	const sid = "ses_v1_000_000_alloc"
	ch, stop := bus.Subscribe(sid)
	drainDone := make(chan struct{})
	go func() {
		defer close(drainDone)
		for range ch {
		}
	}()
	delta := live.Delta{SessionID: sid, ExecID: "r1", ExecEpoch: 1, Generation: 1, ChunkSeq: 1, Text: "x"}
	allocs := testing.AllocsPerRun(200, func() {
		bus.Publish(delta)
	})
	stop()
	<-drainDone
	if allocs != 0 {
		t.Fatalf("MemBus.Publish allocs/run = %.2f, want 0", allocs)
	}

	// 2. WatchStream 推送监听下 200 块受限流式校验仅触发 <= 2 次权威撤回查询。
	revs := &countingRevocations{}
	eval := &policy.Evaluator{
		Revocations: revs,
		Clock:       clock.NewFake(time.Unix(100, 0)),
		WatchAuthority: func(context.Context, string, string) policy.AuthorityWatch {
			return policy.AuthorityWatch{Poll: func() bool { return false }, Stop: func() {}, Trusted: true}
		},
	}
	runStreamDisclosureChecks(ctx, eval, policy.DisclosureRequest{
		Exit:         policy.ExitReplyArtifact,
		SessionID:    "ses_v1_000_000_watch",
		BusinessLine: "bench",
		EndUser:      "u1",
		Destination:  "u1",
		Local:        true,
		TaintContext: policy.TaintContext{
			Provenance: v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED,
			Labels:     []string{policy.UntrustedExternal},
			Sources:    []policy.SourceRef{{Kind: "doc", ID: "d1", BusinessLine: "bench", Epoch: 1}},
		},
	}, 200)
	if got := revs.checks.Load(); got > 2 {
		t.Fatalf("WatchStream revocation checks over 200 chunks = %d, want <= 2", got)
	}

	// 3. PeerMux 16 个并发会话复用单条 TCP 连接。
	remote := live.NewMemBus()
	var newConns atomic.Int32
	srv := httptest.NewUnstartedServer(peer.Handler{Local: remote, Token: "secret"})
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	peerBus := &peer.Bus{
		Client: srv.Client(),
		Local:  live.NewMemBus(),
		Log:    memlog.New(),
		Self:   "http://self.internal",
		Token:  "secret",
		Retry:  20 * time.Millisecond,
	}
	const muxSessions = 16
	gen := ids.Sequential("bg")
	cancels := make([]func(), muxSessions)
	for i := range muxSessions {
		id, err := gen.Session("u")
		if err != nil {
			t.Fatal(err)
		}
		_, follow, cancel := peerBus.SubscribeFollowing(id)
		follow(srv.URL)
		cancels[i] = cancel
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && newConns.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	for _, c := range cancels {
		c()
	}
	if got := newConns.Load(); got != 1 {
		t.Fatalf("PeerMux TCP connections for %d sessions = %d, want 1", muxSessions, got)
	}

	// 4. PostgreSQL WorkQueue 在 5000 条不可认领行 + 1000 条到期停放行存在下平均 Claim 耗时 < 50ms。
	if os.Getenv("YANSHI_TEST_PG") != "" {
		pool, _ := pgtest.Fresh(t)
		clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		q := pgqueue.New(pool, clk, pgqueue.Sessions)
		if _, err := pool.Exec(ctx, `
			INSERT INTO work_items (session_id, leased, holder, token, lease_expires, ord, business_line, priority, ready_at)
			SELECT 'leased-' || i, true, 'w', i, $1, nextval('work_seq'), 'bench', 2, $2
			FROM generate_series(1, 2500) i`, clk.Now().Add(time.Hour), clk.Now()); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO work_items (session_id, leased, parked_until, ord, business_line, priority, ready_at)
			SELECT 'parked-' || i, false, $1, nextval('work_seq'), 'bench', 2, $2
			FROM generate_series(1, 2500) i`, clk.Now().Add(time.Hour), clk.Now()); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO work_items (session_id, leased, parked_until, ord, business_line, priority, ready_at)
			SELECT 'due-' || i, false, $1, nextval('work_seq'), 'bench', 2, $2
			FROM generate_series(1, 1000) i`, clk.Now().Add(-time.Second), clk.Now().Add(-time.Second)); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `ANALYZE work_items`); err != nil {
			t.Fatal(err)
		}
		const readySID = "ses_v1_000_000_gate"
		if err := q.Enqueue(ctx, readySID, workqueue.Class{BusinessLine: "bench", Priority: workqueue.Interactive}); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		const claims = 20
		for range claims {
			lease, err := q.Claim(ctx, "gate-worker", time.Minute, workqueue.Pool{})
			if err != nil {
				t.Fatalf("Claim failed: %v", err)
			}
			if err := q.Release(ctx, lease, true); err != nil {
				t.Fatal(err)
			}
			if err := q.Enqueue(ctx, lease.SessionID, workqueue.Class{BusinessLine: "bench", Priority: workqueue.Interactive}); err != nil {
				t.Fatal(err)
			}
		}
		avg := time.Since(start) / claims
		t.Logf("avg PG Claim+Complete+Enqueue with 5000 inflight + 1000 due rows: %v", avg)
		if avg >= 50*time.Millisecond {
			t.Fatalf("avg Claim latency %v >= 50ms regression ceiling", avg)
		}
	}

	// 5. decider.Client 对同一目标连续 20 次 HandleDecideStream 仅触发 1 次 POST /negotiate。
	var negCalls atomic.Int64
	negProfile := decider.StandardProfile(decider.TierL0Mediated)
	negMux := http.NewServeMux()
	negMux.HandleFunc("POST /negotiate", func(w http.ResponseWriter, r *http.Request) {
		negCalls.Add(1)
		negProfile.HTTPHandler().ServeHTTP(w, r)
	})
	negMux.HandleFunc("POST /decide", func(w http.ResponseWriter, r *http.Request) {
		var req v2.DecideRequest
		if err := protojson.Unmarshal(mustReadAll(t, r), &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		raw, err := protojson.Marshal(&v2.Proposal{
			ProposalId:       "neg-cache-prop",
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
			Control:          &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(raw)
	})
	negSrv := httptest.NewServer(negMux)
	defer negSrv.Close()
	dClient := decider.Client{URL: negSrv.URL, HTTP: negSrv.Client(), Profile: negProfile}
	dReq := &v2.DecideRequest{SessionId: "ses_neg_cache", ExecId: "ex_neg_cache", BizVersion: "1", ExecEpoch: 1}
	for range 20 {
		if _, err := dClient.HandleDecideStream(ctx, dReq, func(decider.DraftDelta) {}); err != nil {
			t.Fatalf("HandleDecideStream: %v", err)
		}
	}
	if got := negCalls.Load(); got != 1 {
		t.Fatalf("POST /negotiate calls over 20 HandleDecideStream requests = %d, want 1", got)
	}

	// 6. State.SessionTaintContext 在 1000 条事件历史完成首次投影后稳态 0 堆分配。
	taintEvents := []*v2.Event{{
		SessionId: "ses_taint_gate",
		Seq:       1,
		Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{
			BusinessLine: "bench", EndUser: "u1", Target: &v2.TargetRef{TargetId: "t1", Version: "v1"},
		}},
	}}
	for i := range 1000 {
		id := fmt.Sprintf("in-%04d", i)
		taintEvents = append(taintEvents, &v2.Event{
			SessionId: "ses_taint_gate",
			Seq:       uint64(i + 2),
			Envelope:  &v2.EventEnvelope{BusinessLine: "bench", Provenance: v2.Provenance_PROVENANCE_USER_DIRECT},
			Payload:   &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: id, InputId: id}},
		})
	}
	taintState, err := session.Reduce(taintEvents)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(taintState.SessionTaintContext().Sources); got != 1000 {
		t.Fatalf("initial taint sources = %d, want 1000", got)
	}
	var taintSink int
	taintAllocs := testing.AllocsPerRun(100, func() {
		taintSink = len(taintState.SessionTaintContext().Sources)
	})
	if taintSink != 1000 || taintAllocs != 0 {
		t.Fatalf("SessionTaintContext sources=%d allocs/run=%.2f, want sources=1000 allocs=0", taintSink, taintAllocs)
	}

	// 7. IdleGate 在 Claim 返回后立即释放，允许第二个 Worker 在第一个阻塞于 Step 时并行认领第二个会话。
	gateClk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	gateQ := memqueue.New(gateClk)
	gateStore := &session.Store{Log: memlog.New(), IDs: ids.Random(), Clock: gateClk}
	for _, s := range []string{"ses_gate_a", "ses_gate_b"} {
		st, err := gateStore.Load(ctx, s)
		if err != nil {
			t.Fatal(err)
		}
		if err := gateStore.Commit(ctx, st,
			&v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{
				BusinessLine: "bench", EndUser: "u1", Target: &v2.TargetRef{TargetId: "t1", Version: "v1"},
			}}},
			&v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "ex-" + s, InputId: "in-" + s}}},
		); err != nil {
			t.Fatal(err)
		}
		if err := gateQ.Enqueue(ctx, s, workqueue.Class{BusinessLine: "bench", Priority: workqueue.Interactive}); err != nil {
			t.Fatal(err)
		}
	}
	gate := &workqueue.IdleGate{Ready: gateQ.Ready(), Min: 10 * time.Millisecond, Max: 50 * time.Millisecond}
	execSvc := newBlockingExecService()
	wCtx, wCancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for _, wid := range []string{"w1", "w2"} {
		w := runtime.New(runtime.Config{
			ID:               wid,
			Store:            gateStore,
			Queue:            gateQ,
			ExecutionService: execSvc,
			Idle:             gate,
			IdleWait:         10 * time.Millisecond,
			LeaseTTL:         5 * time.Second,
		})
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.Run(wCtx)
		}()
	}
	select {
	case <-execSvc.bothEntered:
	case <-time.After(2 * time.Second):
		close(execSvc.release)
		wCancel()
		wg.Wait()
		t.Fatal("second worker did not enter Step in parallel while first worker was blocked in Step")
	}
	close(execSvc.release)
	wCancel()
	wg.Wait()
	if got := execSvc.distinctSessions(); got != 2 {
		t.Fatalf("concurrent IdleGate workers claimed %d distinct sessions, want 2", got)
	}

	// 8. Worker 单轮核心路径 PostgreSQL RTT 预算门禁。
	checkWorkerTurnRTTBudget(t)
}

func mustReadAll(t *testing.T, r *http.Request) []byte {
	t.Helper()
	var buf []byte
	tmp := make([]byte, 4096)
	for {
		n, err := r.Body.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
		}
		if err != nil {
			break
		}
	}
	return buf
}

type blockingExecService struct {
	mu          sync.Mutex
	sessions    map[string]struct{}
	bothEntered chan struct{}
	release     chan struct{}
	once        sync.Once
}

func newBlockingExecService() *blockingExecService {
	return &blockingExecService{
		sessions:    make(map[string]struct{}),
		bothEntered: make(chan struct{}),
		release:     make(chan struct{}),
	}
}

func (b *blockingExecService) distinctSessions() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.sessions)
}

func (b *blockingExecService) ExecutionRoot(_ context.Context, st *session.State, execID string) (string, *v2.ExecutionCallBudget, error) {
	b.mu.Lock()
	b.sessions[st.SessionID] = struct{}{}
	n := len(b.sessions)
	b.mu.Unlock()
	if n >= 2 {
		b.once.Do(func() { close(b.bothEntered) })
	}
	<-b.release
	return execID, nil, nil
}

func (b *blockingExecService) BuildDecideRequest(_ context.Context, st *session.State, execID string, check func(*v2.DecideRequest) error) (*v2.DecideRequest, error) {
	ex := st.Executions.Get(execID)
	req := &v2.DecideRequest{
		SessionId: st.SessionID, ExecId: execID, ExecEpoch: ex.ExecEpoch,
		BizVersion: ex.BizVersion, StateRev: ex.StateRev, FactsThrough: st.Seq,
	}
	return req, check(req)
}

func (b *blockingExecService) SubmitProposalWithState(context.Context, *session.State, *v2.Proposal) (*v2.SubmitProposalResponse, *service.CommittedProposal, error) {
	return &v2.SubmitProposalResponse{Status: v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED}, nil, nil
}

func (b *blockingExecService) DispatchPendingEffectWithEvents(context.Context, *session.State, string, *service.CommittedProposal) (bool, []*v2.Event, error) {
	return false, nil, nil
}
