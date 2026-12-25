// Package peer 让实时增量跨进程送达。
//
// 执行 Attempt 的进程把自己的内部地址写入 AttemptStarted.live_endpoint；
// 订阅方跟随 Session 日志找到当前 Attempt 的执行进程，直接从它的 Handler 拉取增量。
package peer

import (
	"bufio"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// Path 是内部增量接口的路径前缀，其后是 Session ID。
const Path = "/internal/v1/live/"

const tokenHeader = "X-Yanshi-Peer-Token" //nolint:gosec // G101: HTTP header name, not a hardcoded credential

// pingInterval 是空闲时的保活间隔：让中间设备不因空闲断开连接，也让写失败尽早暴露。
const pingInterval = 15 * time.Second

// Handler 把本进程某个 Session 的增量以逐行 JSON 流式输出给其他进程。
// 只应挂在内部监听地址上；Token 非空时要求请求携带相同的令牌。
type Handler struct {
	Local live.Bus
	Token string
}

func (h Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.Token != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get(tokenHeader)), []byte(h.Token)) != 1 {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if r.URL.Path == Path && r.Header.Get("Upgrade") == muxUpgrade {
		h.serveMux(w, r)
		return
	}
	sid := strings.TrimPrefix(r.URL.Path, Path)
	if sid == "" || strings.Contains(sid, "/") {
		http.NotFound(w, r)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	deltas, unsubscribe := h.Local.Subscribe(sid)
	defer unsubscribe()
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	enc := json.NewEncoder(w)
	ping := time.NewTicker(pingInterval)
	defer ping.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case d, ok := <-deltas:
			if !ok {
				_ = enc.Encode(live.Delta{Disconnected: true})
				flusher.Flush()
				return
			}
			if enc.Encode(d) != nil {
				return
			}
		case <-ping.C:
			if _, err := w.Write([]byte("\n")); err != nil {
				return
			}
		}
		flusher.Flush()
	}
}

// Bus 是跨进程的 live.Bus：发布只写本进程；订阅合并本进程的增量与当前 Attempt 执行进程的增量。
// 对同一远端执行进程优先复用一条多路复用连接（yanshi-live-mux/v1）；旧对端自动回退为逐 Session 拉取。
type Bus struct {
	Local *live.MemBus
	Log   eventlog.Log
	// Self 是本进程的内部地址（与 runtime.Config.LiveEndpoint 相同），指向自己的 Attempt 不需要远程拉取。
	Self   string
	Token  string
	Client *http.Client
	// Retry 是连接断开后的重连间隔，默认 1 秒。
	Retry  time.Duration
	Logger *slog.Logger

	mu     sync.Mutex
	muxes  map[string]*muxConn
	legacy map[string]bool
	pulls  map[pullKey]*puller
}

type pullKey struct{ endpoint, sessionID string }

// puller 是到一个执行进程、一个 Session 的拉取连接，收到的增量分发给本进程的全部订阅。
type puller struct {
	subs   map[*live.Queue]struct{}
	cancel context.CancelFunc
}

func (b *Bus) attach(endpoint, sessionID string, out *live.Queue) func() {
	return b.attachMux(endpoint, sessionID, out)
}

func (b *Bus) detachLegacy(endpoint, sessionID string, out *live.Queue) func() {
	k := pullKey{endpoint, sessionID}
	p := b.pulls[k]
	if p == nil {
		return nil
	}
	delete(p.subs, out)
	if len(p.subs) == 0 {
		p.cancel()
		delete(b.pulls, k)
	}
	return nil
}

// attachLegacy 让 out 收到 endpoint 上 sessionID 的增量（逐 Session NDJSON 回退），返回取消函数。
func (b *Bus) attachLegacy(endpoint, sessionID string, out *live.Queue) func() {
	k := pullKey{endpoint, sessionID}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.pulls == nil {
		b.pulls = map[pullKey]*puller{}
	}
	p := b.pulls[k]
	if p == nil {
		ctx, cancel := context.WithCancel(context.Background())
		p = &puller{subs: map[*live.Queue]struct{}{}, cancel: cancel}
		b.pulls[k] = p
		go b.pull(ctx, endpoint, sessionID, func(d live.Delta) {
			b.mu.Lock()
			defer b.mu.Unlock()
			d.Source = endpoint
			if d.Disconnected && b.pulls[k] == p {
				delete(b.pulls, k)
			}
			for sub := range p.subs {
				if d.Disconnected {
					sub.Close()
				} else {
					sub.Offer(d)
				}
			}
		})
	}
	p.subs[out] = struct{}{}
	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			delete(p.subs, out)
			if len(p.subs) == 0 {
				p.cancel()
				if b.pulls[k] == p {
					delete(b.pulls, k)
				}
			}
		})
	}
}

func (b *Bus) Publish(d live.Delta) { b.Local.Publish(d) }

func (b *Bus) Subscribe(sessionID string) (<-chan live.Delta, func()) {
	ctx, cancel := context.WithCancel(context.Background())
	deltas, follow, unsubscribe := b.SubscribeFollowing(sessionID)
	go b.follow(ctx, sessionID, follow)
	return deltas, func() { cancel(); unsubscribe() }
}

func (b *Bus) follow(ctx context.Context, sessionID string, follow func(string)) {
	var after uint64
	var endpoint string
	for {
		events, err := eventlog.ReadAll(ctx, b.Log, sessionID, after)
		if err != nil {
			if !b.sleep(ctx) {
				return
			}
			continue
		}
		if len(events) > 0 {
			after = events[len(events)-1].GetSeq()
			endpoint = live.Endpoint(endpoint, events)
			follow(endpoint)
		}
		if _, err := b.Log.Wait(ctx, sessionID, after); err != nil && !b.sleep(ctx) {
			return
		}
	}
}

// pull 从 endpoint 持续拉取增量交给 emit，断开后按 Retry 重连，直到 ctx 结束。
func (b *Bus) pull(ctx context.Context, endpoint, sessionID string, emit func(live.Delta)) {
	for {
		err := b.stream(ctx, endpoint, sessionID, emit)
		if ctx.Err() != nil || errors.Is(err, errControlOverflow) {
			return
		}
		if b.Logger != nil {
			b.Logger.Debug("live peer stream ended", "session", sessionID, "err_code", tracing.ErrorCode(err))
		}
		if !b.sleep(ctx) {
			return
		}
	}
}

var errControlOverflow = errors.New("live peer control queue overflow")

func (b *Bus) stream(ctx context.Context, endpoint, sessionID string, emit func(live.Delta)) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(endpoint, "/")+Path+url.PathEscape(sessionID), nil) //nolint:gosec // G704: operator-configured internal peer URL
	if err != nil {
		return err
	}
	if b.Token != "" {
		req.Header.Set(tokenHeader, b.Token)
	}
	client := b.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req) //nolint:gosec // G704: operator-configured internal peer URL
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("live peer %s: http %d", endpoint, resp.StatusCode)
	}
	metrics.LivePeerStreams.Inc()
	defer metrics.LivePeerStreams.Dec()
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		if len(sc.Bytes()) == 0 {
			continue // 保活
		}
		var d live.Delta
		if err := json.Unmarshal(sc.Bytes(), &d); err != nil {
			return err
		}
		if d.Disconnected {
			emit(d)
			return errControlOverflow
		}
		if d.SessionID == sessionID {
			emit(d)
		}
	}
	return sc.Err()
}

func (b *Bus) sleep(ctx context.Context) bool {
	d := b.Retry
	if d == 0 {
		d = time.Second
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

var _ live.Follower = (*Bus)(nil)

// SubscribeFollowing 与 Subscribe 相同，但由调用方通过 follow 告知执行进程，不读取日志。
func (b *Bus) SubscribeFollowing(sessionID string) (<-chan live.Delta, func(endpoint string), func()) {
	out := live.NewQueue()
	unsubscribe := b.Local.SubscribeQueue(sessionID, out)
	var mu sync.Mutex
	var closed bool
	connected, stop := "", func() {}
	follow := func(endpoint string) {
		if endpoint == b.Self {
			endpoint = ""
		}
		mu.Lock()
		defer mu.Unlock()
		if endpoint == connected || closed {
			return
		}
		stop()
		if connected != "" {
			out.DropSource(connected)
		}
		connected, stop = endpoint, func() {}
		if endpoint != "" {
			stop = b.attach(endpoint, sessionID, out)
		}
	}
	return out.Deltas(), follow, func() {
		unsubscribe()
		mu.Lock()
		defer mu.Unlock()
		closed = true
		stop()
		out.Close()
	}
}
