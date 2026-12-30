// Package peer 让实时增量跨进程送达。
//
// 执行 Attempt 的进程把自己的内部地址写入 AttemptStarted.live_endpoint；
// 订阅方跟随 Session 日志找到当前 Attempt 的执行进程，直接从它的 Handler 拉取增量。
package peer

import (
	"context"
	"crypto/subtle"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/spi/livebus"
)

// Path 是内部多路复用增量接口的路径。
const Path = "/internal/v2/live"

const tokenHeader = "X-Yanshi-Peer-Token" //nolint:gosec // G101: HTTP header name, not a hardcoded credential

// pingInterval 是空闲时的保活间隔：让中间设备不因空闲断开连接，也让写失败尽早暴露。
const pingInterval = 15 * time.Second

// Handler 通过多路复用连接（yanshi-live-mux/v1）把本进程 Session 的增量输出给其他进程。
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
	if r.URL.Path != Path {
		http.NotFound(w, r)
		return
	}
	if r.Header.Get("Upgrade") != muxUpgrade {
		http.Error(w, "upgrade required", http.StatusUpgradeRequired)
		return
	}
	h.serveMux(w, r)
}

// Bus 是跨进程的 live.Bus：发布只写本进程；订阅合并本进程的增量与当前 Attempt 执行进程的增量。
// 对同一远端执行进程复用一条多路复用连接（yanshi-live-mux/v1）。
type Bus struct {
	Local livebus.LocalBus
	Log   livebus.EventLogReader
	// Self 是本进程的内部地址（与 runtime.Config.LiveEndpoint 相同），指向自己的 Attempt 不需要远程拉取。
	Self   string
	Token  string
	Client *http.Client
	// Retry 是连接断开后的基础重连间隔（指数退避并附带抖动），默认 1 秒。
	Retry  time.Duration
	Logger *slog.Logger

	mu    sync.Mutex
	muxes map[string]*muxConn
}

func (b *Bus) attach(endpoint, sessionID string, out *live.Queue) func() {
	return b.attachMux(endpoint, sessionID, out)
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
	var streak int
	for {
		events, err := b.Log.Read(ctx, sessionID, after, 0)
		if err == nil && !eventlog.Contiguous(events, sessionID, after) {
			err = eventlog.ErrInvalidPage
		}
		if err != nil {
			if !b.sleepBackoff(ctx, streak) {
				return
			}
			streak = min(streak+1, 4)
			continue
		}
		streak = 0
		if len(events) > 0 {
			after = events[len(events)-1].GetSeq()
			endpoint = live.Endpoint(endpoint, events)
			follow(endpoint)
		}
		if _, err := b.Log.Wait(ctx, sessionID, after); err != nil && !b.sleepBackoff(ctx, streak) {
			return
		}
	}
}

func (b *Bus) sleepBackoff(ctx context.Context, streak int) bool {
	base := b.Retry
	if base <= 0 {
		base = time.Second
	}
	ceiling := min(base<<min(streak, 4), 16*base)
	half := ceiling / 2
	d := half
	if half > 0 {
		d += time.Duration(rand.Int64N(int64(half) + 1)) //nolint:gosec // G404: non-security reconnect jitter
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

var _ live.Follower = (*Bus)(nil)

// SubscribeFollowing 与 Subscribe 相同，但由调用方通过 follow 告知执行进程，不读取日志。
func (b *Bus) SubscribeFollowing(sessionID string) (<-chan live.Delta, func(endpoint string), func()) {
	out := live.NewQueue()
	unsubscribe := b.Local.SubscribeSink(sessionID, out)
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
