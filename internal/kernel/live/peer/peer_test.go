package peer

import (
	"bufio"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

// countingBus 记录当前订阅数，用于观察远程拉取连接是否建立或断开。
type countingBus struct {
	*live.MemBus
	subs atomic.Int32
}

func (c *countingBus) Subscribe(sid string) (<-chan live.Delta, func()) {
	c.subs.Add(1)
	ch, cancel := c.MemBus.Subscribe(sid)
	return ch, func() { cancel(); c.subs.Add(-1) }
}

// process 是一个"进程"：本地 MemBus 与对外的内部增量接口。
type process struct {
	bus *countingBus
	url string
}

// 两个不同主机名经同一个内存 HTTP 客户端访问，仍按 endpoint 区分来源。
func newPeers(t *testing.T) (*process, *process, *http.Client) {
	mux := http.NewServeMux()
	register := func(host string) *process {
		p := &process{bus: &countingBus{MemBus: live.NewMemBus()}, url: "http://" + host}
		mux.Handle(host+Path, Handler{Local: p.bus, Token: "secret"})
		return p
	}
	a, b := register("a.example.com"), register("b.example.com")
	return a, b, httptest.NewTestServer(t, mux).Client()
}

type fixture struct {
	t     *testing.T
	store *session.Store
	st    *session.State
}

func newFixture(t *testing.T) *fixture {
	f := &fixture{t: t, store: &session.Store{Log: memlog.New(), IDs: ids.Sequential("e"), Clock: clock.Real{}}}
	f.st = &session.State{SessionID: "ses_v1_000_000_s1"}
	f.commit(&v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "bl", EndUser: "u", Target: &v2.TargetRef{TargetId: "t", Version: "v1"}}}})
	f.commit(&v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "r1"}}})
	return f
}

func (f *fixture) commit(e *v2.Event) {
	f.t.Helper()
	if err := f.store.Commit(context.Background(), f.st, e); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) attempt(n uint32, endpoint string) {
	f.commit(&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: "r1", BizVersion: "v1", ExecEpoch: uint64(n), LiveEndpoint: endpoint}}})
}

// receive 持续在 from 上发布带 text 的增量，直到订阅方收到（远程连接是异步建立的）。
func receive(t *testing.T, from *live.MemBus, deltas <-chan live.Delta, text string) {
	t.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case d := <-deltas:
			if d.Text == text {
				return
			}
		case <-tick.C:
			from.Publish(live.Delta{SessionID: "ses_v1_000_000_s1", ExecID: "r1", Text: text})
		case <-deadline:
			t.Fatalf("delta %q never arrived", text)
		}
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestDeltasFollowTheExecutingProcess(t *testing.T) {
	f := newFixture(t)
	a, c, client := newPeers(t)
	local := live.NewMemBus()
	b := &Bus{Client: client, Local: local, Log: f.store.Log, Self: "http://b.internal", Token: "secret", Retry: 20 * time.Millisecond}
	deltas, cancel := b.Subscribe("ses_v1_000_000_s1")
	defer cancel()

	// 本进程发布的增量照常送达。
	receive(t, local, deltas, "local")

	// Execution 在进程 A 上执行：从 A 拉取。
	f.attempt(1, a.url)
	receive(t, a.bus.MemBus, deltas, "from a")

	// 被进程 C 接管：断开 A，改从 C 拉取。
	f.attempt(2, c.url)
	receive(t, c.bus.MemBus, deltas, "from c")
	eventually(t, "disconnect from a", func() bool { return a.bus.subs.Load() == 0 })

	// 挂起：不再拉取。
	f.commit(&v2.Event{Payload: &v2.Event_ExecutionSuspended{ExecutionSuspended: &v2.ExecutionSuspended{ExecId: "r1", ExecEpoch: 2}}})
	eventually(t, "disconnect from c", func() bool { return c.bus.subs.Load() == 0 })

	// 恢复到本进程：只用本地增量，不建立远程连接。
	f.attempt(3, b.Self)
	receive(t, local, deltas, "local again")
	if a.bus.subs.Load() != 0 || c.bus.subs.Load() != 0 {
		t.Fatal("subscribed to a remote process for a local attempt")
	}

	cancel()
}

func TestHandlerRequiresToken(t *testing.T) {
	p, _, client := newPeers(t)
	resp, err := client.Get(p.url + Path)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", resp.StatusCode)
	}
}

func TestSubscribeFollowingIsDrivenByCaller(t *testing.T) {
	a, c, client := newPeers(t)
	local := live.NewMemBus()
	b := &Bus{Client: client, Local: local, Log: memlog.New(), Self: "http://b.internal", Token: "secret", Retry: 20 * time.Millisecond}
	deltas, follow, cancel := b.SubscribeFollowing("ses_v1_000_000_s1")
	defer cancel()

	receive(t, local, deltas, "local")
	follow(a.url)
	receive(t, a.bus.MemBus, deltas, "from a")
	follow(c.url)
	receive(t, c.bus.MemBus, deltas, "from c")
	eventually(t, "disconnect from a", func() bool { return a.bus.subs.Load() == 0 })
	follow("")
	eventually(t, "disconnect from c", func() bool { return c.bus.subs.Load() == 0 })
	follow(b.Self)
	receive(t, local, deltas, "local again")
	if a.bus.subs.Load() != 0 || c.bus.subs.Load() != 0 {
		t.Fatal("pulled from a remote process for a local attempt")
	}
}

func TestEndpointFollowsAttempts(t *testing.T) {
	ev := func(p any) *v2.Event {
		switch p := p.(type) {
		case *v2.ExecutionStarted:
			return &v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: p}}
		case *v2.ExecutionSuspended:
			return &v2.Event{Payload: &v2.Event_ExecutionSuspended{ExecutionSuspended: p}}
		}
		return &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{}}}
	}
	if got := live.Endpoint("x", []*v2.Event{ev(&v2.ExecutionStarted{LiveEndpoint: "a"}), ev(nil)}); got != "a" {
		t.Fatalf("after attempt = %q", got)
	}
	if got := live.Endpoint("a", []*v2.Event{ev(&v2.ExecutionSuspended{})}); got != "" {
		t.Fatalf("after suspend = %q", got)
	}
}

// TestRemoteLateSubscriberGetsSnapshot：执行进程把正在生成的草稿补发给晚加入的远程订阅者。
func TestRemoteLateSubscriberGetsSnapshot(t *testing.T) {
	a, _, client := newPeers(t)
	a.bus.Publish(live.Delta{SessionID: "ses_v1_000_000_s1", ExecID: "r1", ExecEpoch: 1, AfterSeq: 3, Text: "so far"})
	b := &Bus{Client: client, Local: live.NewMemBus(), Log: memlog.New(), Self: "http://b.internal", Token: "secret", Retry: 20 * time.Millisecond}
	deltas, follow, cancel := b.SubscribeFollowing("ses_v1_000_000_s1")
	defer cancel()
	follow(a.url)
	select {
	case d := <-deltas:
		if !d.Snapshot || d.Text != "so far" || d.AfterSeq != 3 {
			t.Fatalf("first remote delta = %+v", d)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no snapshot from the executing process")
	}
}

// TestSubscriptionsShareOnePull：同一 Session 在本进程的多个订阅共用一条到执行进程的拉取连接；
// 每个订阅都收到增量；最后一个订阅取消时连接断开。
func TestSubscriptionsShareOnePull(t *testing.T) {
	a, _, client := newPeers(t)
	b := &Bus{Client: client, Local: live.NewMemBus(), Log: memlog.New(), Self: "http://b.internal", Token: "secret", Retry: 20 * time.Millisecond}
	d1, follow1, cancel1 := b.SubscribeFollowing("ses_v1_000_000_s1")
	d2, follow2, cancel2 := b.SubscribeFollowing("ses_v1_000_000_s1")
	follow1(a.url)
	follow2(a.url)
	receive(t, a.bus.MemBus, d1, "both")
	receive(t, a.bus.MemBus, d2, "both")
	if n := a.bus.subs.Load(); n != 1 {
		t.Fatalf("%d pull connections for one session, want 1", n)
	}
	cancel1()
	receive(t, a.bus.MemBus, d2, "still")
	if n := a.bus.subs.Load(); n != 1 {
		t.Fatalf("%d pull connections after one subscriber left", n)
	}
	cancel2()
	eventually(t, "disconnect after the last subscriber", func() bool { return a.bus.subs.Load() == 0 })
}

func TestRemoteSourceSwitchFencesQueuedNDJSON(t *testing.T) {
	a, b, client := newPeers(t)
	bus := &Bus{Client: client, Local: live.NewMemBus(), Token: "secret"}
	deltas, follow, stop := bus.SubscribeFollowing("ses_v1_000_000_s1")
	defer stop()
	follow(a.url)
	eventually(t, "first peer", func() bool { return a.bus.subs.Load() == 1 })
	old := live.Delta{SessionID: "ses_v1_000_000_s1", StreamID: "r", ExecID: "r", ExecEpoch: 1, Generation: 1<<32 | 1, ChunkSeq: 1, Text: "old"}
	a.bus.Publish(old)
	eventually(t, "queued old callback", func() bool { return len(deltas) == 1 })
	follow(b.url)
	a.bus.Publish(old.Cancel("interrupted"))
	eventually(t, "next peer", func() bool { return b.bus.subs.Load() == 1 })
	next := old
	next.ExecEpoch, next.Generation, next.Text = 2, 2<<32|1, "new"
	b.bus.Publish(next)
	select {
	case got := <-deltas:
		if got.Generation != next.Generation || got.Text != "new" {
			t.Fatalf("换源后收到 %+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("新来源未送达")
	}
	b.bus.Publish(next.Cancel("interrupted"))
	select {
	case got := <-deltas:
		if got.CancelID == "" || got.Generation != next.Generation {
			t.Fatalf("取消未透传：%+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("取消未送达")
	}
}

type blockingMuxConn struct {
	net.Conn
	gate     chan struct{}
	once     sync.Once
	stalling atomic.Bool
	entered  chan struct{}
}

func (c *blockingMuxConn) Write(p []byte) (int, error) {
	if c.stalling.Load() {
		c.once.Do(func() {
			close(c.entered)
			<-c.gate
		})
	}
	return c.Conn.Write(p)
}

type blockingHijacker struct {
	http.ResponseWriter
	gate    chan struct{}
	entered chan struct{}
	onConn  func(*blockingMuxConn)
}

func (w *blockingHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	c, brw, err := w.ResponseWriter.(http.Hijacker).Hijack()
	if err != nil {
		return nil, nil, err
	}
	bc := &blockingMuxConn{Conn: c, gate: w.gate, entered: w.entered}
	w.onConn(bc)
	return bc, bufio.NewReadWriter(brw.Reader, bufio.NewWriter(bc)), nil
}

func TestUpstreamControlOverflowSignalsDisconnected(t *testing.T) {
	local := &countingBus{MemBus: live.NewMemBus()}
	gate, entered := make(chan struct{}), make(chan struct{})
	h := Handler{Local: local}
	var conn atomic.Pointer[blockingMuxConn]
	srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(&blockingHijacker{ResponseWriter: w, gate: gate, entered: entered, onConn: conn.Store}, r)
	}))
	downstream := &Bus{Client: srv.Client(), Local: live.NewMemBus(), Self: "http://self.internal", Retry: 20 * time.Millisecond}
	const sid = "ses_v1_000_000_overflow"
	deltas, follow, stop := downstream.SubscribeFollowing(sid)
	defer stop()
	follow(srv.URL)
	eventually(t, "upstream subscribed", func() bool { return local.subs.Load() == 1 && conn.Load() != nil })
	conn.Load().stalling.Store(true)
	local.Publish(live.Delta{SessionID: sid, ExecID: "run", Generation: 1}.Cancel("stall"))
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(gate)
		t.Fatal("mux writer did not stall")
	}
	for g := uint64(2); g <= 300; g++ {
		local.Publish(live.Delta{SessionID: sid, ExecID: "run", Generation: g}.Cancel("overflow"))
	}
	close(gate)
	deadline := time.After(5 * time.Second)
	for {
		select {
		case _, ok := <-deltas:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("upstream overflow did not close mux subscription")
		}
	}
}

// TestLocalPublishIsQueuedSynchronously 确保本地 Publish 与 End 在返回前已同步进入订阅队列，
// 满足 feed/drafts.go “Worker 先发布 End 再提交” 的不变量，不依赖异步转发协程调度。
func TestLocalPublishIsQueuedSynchronously(t *testing.T) {
	b := &Bus{Local: live.NewMemBus(), Log: memlog.New(), Self: "http://b.internal", Token: "secret"}
	const sid = "ses_v1_000_000_sync"
	deltas, _, cancel := b.SubscribeFollowing(sid)
	defer cancel()

	chunk := live.Delta{SessionID: sid, StreamID: "r1", ExecID: "r1", ExecEpoch: 1, Generation: 1, ChunkSeq: 1, Text: "tail"}
	end := live.Delta{SessionID: sid, StreamID: "r1", ExecID: "r1", ExecEpoch: 1, Generation: 1, End: true}
	b.Publish(chunk)
	b.Publish(end)

	select {
	case got := <-deltas:
		if got.Text != "tail" || got.End {
			t.Fatalf("first delta = %+v, want chunk \"tail\"", got)
		}
	default:
		t.Fatal("local chunk was not queued synchronously")
	}
	select {
	case got := <-deltas:
		if !got.End || got.Generation != 1 {
			t.Fatalf("second delta = %+v, want End", got)
		}
	default:
		t.Fatal("local End was not queued synchronously")
	}
}

func TestMultipleSessionsShareSingleMuxConnection(t *testing.T) {
	remote := &countingBus{MemBus: live.NewMemBus()}
	var requests atomic.Int32
	h := Handler{Local: remote, Token: "secret"}
	srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		h.ServeHTTP(w, r)
	}))
	b := &Bus{Client: srv.Client(), Local: live.NewMemBus(), Log: memlog.New(), Self: "http://self.internal", Token: "secret", Retry: 20 * time.Millisecond}

	const n = 32
	gen := ids.Sequential("mux")
	sids := make([]string, n)
	deltas := make([]<-chan live.Delta, n)
	cancels := make([]func(), n)
	for i := range n {
		sid, err := gen.Session("u")
		if err != nil {
			t.Fatal(err)
		}
		sids[i] = sid
		var follow func(string)
		deltas[i], follow, cancels[i] = b.SubscribeFollowing(sid)
		follow(srv.URL)
	}
	eventually(t, "all 32 sessions subscribed on remote", func() bool { return remote.subs.Load() == n })
	if got := requests.Load(); got != 1 {
		t.Fatalf("HTTP requests for %d sessions = %d, want 1 multiplexed connection", n, got)
	}
	for i, sid := range sids {
		remote.Publish(live.Delta{SessionID: sid, ExecID: "r", ExecEpoch: 1, Generation: 1, ChunkSeq: 1, Text: sid})
		select {
		case got := <-deltas[i]:
			if got.Text != sid {
				t.Fatalf("session %d got %q, want %q", i, got.Text, sid)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("session %d delta timed out", i)
		}
	}
	for _, cancel := range cancels {
		cancel()
	}
	eventually(t, "all remote subscriptions closed", func() bool { return remote.subs.Load() == 0 })
}
