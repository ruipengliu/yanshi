package benchgate_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/live/peer"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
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
	log := pglog.New(pool, notifier)
	q := pgqueue.New(pool, clk, pgqueue.Sessions)

	const sid = "ses_v1_000_000_bench"
	if _, err := log.Append(ctx, sid, 0, nil, &v2.Event{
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
		if _, err := log.Append(ctx, sid, seq, nil, ev); err != nil {
			b.Fatal(err)
		}
		seq++
		if err := q.Enqueue(ctx, sid, workqueue.Class{BusinessLine: "bench", Priority: workqueue.Interactive}); err != nil {
			b.Fatal(err)
		}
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

func BenchmarkBuildDecideRequest(b *testing.B) {
	st := &session.State{
		SessionID: "ses_v1_000_000_dec",
		Seq:       2,
		Created:   &v2.SessionCreated{BusinessLine: "bench", EndUser: "u1", Target: &v2.TargetRef{TargetId: "t1", Version: "v1"}},
	}
	for i := range 128 {
		id := fmt.Sprintf("in-%04d", i)
		st.History = append(st.History,
			&v2.Event{
				Envelope: &v2.EventEnvelope{BusinessLine: "bench", Provenance: v2.Provenance_PROVENANCE_USER_DIRECT},
				Payload:  &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: id, InputId: id}},
			},
			&v2.Event{Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{ExecId: id}}},
		)
	}
	st.Executions = map[string]*session.Execution{
		"live": {ExecID: "live", ExecEpoch: 1, Active: true, Status: session.ExecutionRunning, StateRev: 1},
	}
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
	delta := live.Delta{SessionID: sid, RunID: "r1", Attempt: 1, Generation: 1, ChunkSeq: 1, Text: "x"}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		bus.Publish(delta)
	}
	b.StopTimer()
	stop()
	<-drainDone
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
	delta := live.Delta{SessionID: sid, RunID: "r1", Attempt: 1, Generation: 1, ChunkSeq: 1, Text: "x"}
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

	// 4. PostgreSQL WorkQueue 在 5000 条不可认领行存在下平均 Claim 耗时 < 50ms。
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
			if err := q.Enqueue(ctx, readySID, workqueue.Class{BusinessLine: "bench", Priority: workqueue.Interactive}); err != nil {
				t.Fatal(err)
			}
		}
		avg := time.Since(start) / claims
		t.Logf("avg PG Claim+Complete+Enqueue with 5000 inflight rows: %v", avg)
		if avg >= 50*time.Millisecond {
			t.Fatalf("avg Claim latency %v >= 50ms regression ceiling", avg)
		}
	}
}
