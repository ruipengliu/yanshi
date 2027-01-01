package pg

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// Topic 是通知的主题。通知的负载为键（事件主题使用会话标识的摘要），或 "键:值"——值是单调递增的数字
// （如日志末尾 seq），等待者可以直接用它判断条件，而不必再查询（WaitAbove）。
type Topic string

const (
	TopicEvents Topic = "yanshi_events"
	TopicInbox  Topic = "yanshi_inbox"
	// TopicOutbox 只提示本业务线重查；不能用通知的到达推导安全水位。
	TopicOutbox Topic = "yanshi_outbox"
	// TopicWork 的负载是队列表名：有新工作入队（workqueue.Signaler）。
	TopicWork Topic = "yanshi_work"
	// TopicPresence 的负载是 Session ID：其在场内容有变化。
	TopicPresence Topic = "yanshi_presence"
	// TopicDeletions 的负载是 Session ID：它有了删除记录，订阅它的事件流随之结束。
	TopicDeletions Topic = "yanshi_deletions"
	// TopicModelStreams 的负载是 Session ID，提示 owner 复查流的租约与取消。
	TopicModelStreams Topic = "yanshi_model_streams"
	// TopicAuthority 的负载是 "eu:<EndUser>" 或 "ses:<SessionID>"，提示撤回、同意变更或工件封禁。
	TopicAuthority Topic = "yanshi_authority"
)

// Notifier 用一条专用连接 LISTEN 通知频道，并按 (频道, 键) 把通知分发给订阅者。
//
// 频道按分片命名（Channel）：主题加上键的哈希分片。连接只 LISTEN 本进程有订阅者的频道，
// 每条通知因此只送到关心它的进程；分片数为 1 时频道名就是主题名。分片数是部署配置，所有进程必须一致：
// 不一致时通知发到对方没有监听的频道，等待者只能靠校准兜底。
//
// 通知只是"可能有变化"的提示，订阅者收到后重新检查状态。合并等待可避免轮询负载随空闲订阅数增长。
// 通知可能丢失，以下情况需要补查状态。
//   - 频道的 LISTEN 尚未生效：生效后唤醒该频道的订阅者重查；等待者在 LISTEN 生效之后才做第一次检查；
//   - 连接断开或半开：心跳（本连接定期 NOTIFY 自己监听的私有频道）在 HeartbeatTimeout 内没有回来即重建连接；
//     重建后缓存作废，全部键按 RecheckRate 分批重查，而不是同时重查；
//   - 其余无法预见的情形：校准按轮转顺序唤醒订阅者重查，每个键至多每 CalibrateInterval 一次，
//     且每秒不超过 CalibrateBudget 个键。
type Notifier struct {
	pool      *pgxpool.Pool
	authority *pgxpool.Pool
	logger    *slog.Logger
	shards    uint32
	prefix    string

	// Heartbeat 是心跳间隔，HeartbeatTimeout 是心跳未回来即判定连接失效的时限。
	Heartbeat, HeartbeatTimeout time.Duration
	// CalibrateInterval 是每个键两次校准之间的目标间隔；CalibrateBudget 是每秒至多校准的键数，键很多时
	// 间隔随之拉长。RecheckRate 是连接重建后每秒重查的键数。
	CalibrateInterval time.Duration
	CalibrateBudget   float64
	RecheckRate       float64

	running atomic.Bool

	mu   sync.Mutex
	subs map[string]map[*subscription]struct{}
	// ring 是有订阅者的键的轮转顺序（校准）；inRing 防止重复加入；credit 是尚未用掉的校准额度。
	ring   []string
	inRing map[string]bool
	cursor int
	credit float64
	// pending 是连接重建后待重查的键。
	pending []string
	// listening 是当前连接已经 LISTEN 的频道。频道在连接存续期间只增不减：取消监听后再监听，
	// 中间的通知会丢失，而缓存（latest）会把丢失前的旧值当作最新值。
	listening map[string]bool
	// warmChannels 记录需要预先 LISTEN 的频道，便于本地提交后直接更新 latest 缓存。
	warmChannels map[string]bool
	// added 在有订阅者的频道尚未 LISTEN 时收到信号，使监听循环中断等待、补上 LISTEN。
	added     chan struct{}
	committed chan struct{}
	// latest 是各键最近通知的值，只记录已 LISTEN 频道上的通知，因此只要记录始于本次连接建立之后，
	// 它就是可信的：缓存中没有更新的值，说明对应的通知尚未到达（到达时会唤醒等待者）。
	// 连接失效时清空（期间的通知可能丢失）；按最近使用淘汰，缺失的键回退到查询。
	latest *lru
	// generation 在每次建立连接并完成 LISTEN 后加一。
	generation uint64
	// pid 是 LISTEN 连接的后端进程号（诊断与测试）。
	pid atomic.Uint32
	// connected 表示 LISTEN 连接已建立、已有订阅的频道都已 LISTEN（就绪检查）。
	connected  atomic.Bool
	relayReady atomic.Bool
}

const latestCap = 100_000

// 默认值见 Notifier 的字段说明。
const (
	DefaultHeartbeat         = 10 * time.Second
	DefaultHeartbeatTimeout  = 10 * time.Second
	DefaultCalibrateInterval = 5 * time.Minute
	DefaultCalibrateBudget   = 50
	DefaultRecheckRate       = 2000
)

// listenWait 是等待者等 LISTEN 生效的上限：监听循环卡住时不至于永远不做第一次检查。
const listenWait = 5 * time.Second

// calibrateTick 是校准与重查的节拍。
const calibrateTick = 100 * time.Millisecond

var errHeartbeat = errors.New("pg notifier: heartbeat not received")

func NewNotifier(pool *pgxpool.Pool, logger *slog.Logger) *Notifier {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Notifier{pool: pool, logger: logger, shards: 1, prefix: notifierSchemaPrefix(pool), subs: map[string]map[*subscription]struct{}{},
		inRing: map[string]bool{}, listening: map[string]bool{}, warmChannels: map[string]bool{}, added: make(chan struct{}, 1), committed: make(chan struct{}, 1), latest: newLRU(latestCap),
		Heartbeat: DefaultHeartbeat, HeartbeatTimeout: DefaultHeartbeatTimeout, CalibrateInterval: DefaultCalibrateInterval,
		CalibrateBudget: DefaultCalibrateBudget, RecheckRate: DefaultRecheckRate}
}

// WithShards 设置通知分片数（默认 1），须在 Run 与任何订阅之前调用。
func (n *Notifier) WithShards(shards int) *Notifier {
	n.shards = 1
	if shards > 1 {
		if uint64(shards) > math.MaxUint32 {
			n.shards = math.MaxUint32
		} else {
			n.shards = uint32(shards)
		}
	}
	return n
}

// Channel 返回 (topic, key) 的通知所在频道。nil 的 Notifier（未启用通知）使用单一分片。
func (n *Notifier) Channel(topic Topic, key string) string {
	if n == nil {
		return string(topic)
	}
	if n.shards <= 1 {
		return n.prefix + string(topic)
	}
	h := fnv.New32a()
	h.Write([]byte(key))
	return fmt.Sprintf("%s%s_%d", n.prefix, topic, h.Sum32()%n.shards)
}

// Listening 报告指定频道当前是否已在 LISTEN 连接上生效。
func (n *Notifier) Listening(channel string) bool {
	if n == nil {
		return false
	}
	n.mu.Lock()
	ok := n.listening[channel]
	n.mu.Unlock()
	return ok
}

// Run 维持 LISTEN 连接直到 ctx 结束，断开后重连；同时执行校准与重连后的重查。
func (n *Notifier) Run(ctx context.Context) {
	n.running.Store(true)
	defer n.running.Store(false)
	defer n.connected.Store(false)
	var workers sync.WaitGroup
	workers.Go(func() { n.calibrateLoop(ctx) })
	defer workers.Wait()
	backoff := 250 * time.Millisecond
	for ctx.Err() == nil {
		started := time.Now()
		err := n.listen(ctx)
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) >= n.HeartbeatTimeout {
			backoff = 250 * time.Millisecond
		}
		n.connected.Store(false)
		n.logger.Warn("pg notifier reconnecting", "err_code", tracing.ErrorCode(err))
		n.invalidate() // 断线期间可能漏掉通知：缓存作废，重连后分批重查
		wait := jitterDuration(backoff)
		backoff = min(backoff*2, 4*time.Second)
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
}

// Generation 返回连接的代：每次建立连接并完成 LISTEN 后加一。
func (n *Notifier) Generation() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.generation
}

// ListenerPID 返回当前 LISTEN 连接的后端进程号，没有连接时为 0。用于诊断与测试。
func (n *Notifier) ListenerPID() uint32 { return n.pid.Load() }

func (n *Notifier) listen(ctx context.Context) error {
	conn, err := n.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	fail := func(err error) error {
		// 连接状态未知，丢弃而不是放回池中。
		_ = conn.Conn().Close(context.Background())
		return err
	}
	if _, err := n.verifyConnection(ctx, conn.Conn()); err != nil {
		return fail(err)
	}
	// exec 在本连接上执行一条语句，以 HeartbeatTimeout 为时限：连接半开时语句回不来，不限时就会卡在这里，
	// 同一循环里的心跳检查永远走不到。
	exec := func(sql string) error {
		sctx, cancel := context.WithTimeout(ctx, n.HeartbeatTimeout)
		defer cancel()
		_, err := conn.Exec(sctx, sql)
		return err
	}
	n.pid.Store(conn.Conn().PgConn().PID())
	hbChannel := fmt.Sprintf("yanshi_hb_%d_%d", conn.Conn().PgConn().PID(), time.Now().UnixNano())
	if err := exec("LISTEN " + pgx.Identifier{hbChannel}.Sanitize()); err != nil {
		return fail(err)
	}
	// 一次监听连接对应一轮投递。断线后立即撤销本轮的授权与就绪状态，
	// 重连必须重新核验主库，不能沿用上一次校验的投递连接。
	relayCtx, stopRelay := context.WithCancel(ctx)
	var relay sync.WaitGroup
	relay.Go(func() { n.relayLoop(relayCtx) })
	defer func() {
		n.connected.Store(false)
		stopRelay()
		relay.Wait()
	}()
	n.mu.Lock()
	clear(n.listening)
	reconnect := n.generation > 0
	n.mu.Unlock()
	var waitMu sync.Mutex
	var cancelWait context.CancelFunc
	var pendingAdd bool
	stopAdded := make(chan struct{})
	addedDone := make(chan struct{})
	go func() {
		defer close(addedDone)
		for {
			select {
			case <-stopAdded:
				return
			case <-n.added:
				waitMu.Lock()
				if cancelWait != nil {
					cancelWait()
				} else {
					pendingAdd = true
				}
				waitMu.Unlock()
			}
		}
	}()
	defer func() {
		close(stopAdded)
		<-addedDone
	}()
	first := true
	nextBeat, sentAt := time.Now().Add(n.Heartbeat), time.Time{}
	for {
		waitMu.Lock()
		pendingAdd = false
		waitMu.Unlock()
		if chs := n.unlistened(); len(chs) > 0 {
			var batch pgx.Batch
			for _, ch := range chs {
				batch.Queue("LISTEN " + pgx.Identifier{ch}.Sanitize())
			}
			timeout := max(n.HeartbeatTimeout, time.Duration(len(chs))*50*time.Millisecond)
			sctx, cancel := context.WithTimeout(ctx, timeout)
			err := conn.SendBatch(sctx, &batch).Close()
			cancel()
			if err != nil {
				return fail(err)
			}
			for _, ch := range chs {
				n.markListening(ch, first && reconnect)
			}
		}
		if first {
			n.onConnected(reconnect)
			first = false
		}
		now := time.Now()
		if !sentAt.IsZero() && now.Sub(sentAt) >= n.HeartbeatTimeout {
			return fail(errHeartbeat)
		}
		if sentAt.IsZero() && !now.Before(nextBeat) {
			// 在本连接上 NOTIFY 自己监听的私有频道：语句往返说明连接仍在（半开的连接在时限内回不来），
			// 收到这条通知说明 LISTEN 仍然生效。不经连接池，池被占满时不会误判。
			if err := exec("NOTIFY " + pgx.Identifier{hbChannel}.Sanitize()); err != nil {
				return fail(fmt.Errorf("%w: %w", errHeartbeat, err))
			}
			sentAt, nextBeat = now, now.Add(n.Heartbeat)
		}
		wake := nextBeat
		if !sentAt.IsZero() {
			wake = sentAt.Add(n.HeartbeatTimeout)
		}
		// 等待通知、新频道要监听或心跳到点。中断等待（取消 ctx）不会关闭连接：pgx 以读超时实现取消，
		// 未读完的消息留在缓冲区中，下次等待继续读取。
		wctx, cancel := context.WithDeadline(ctx, wake)
		waitMu.Lock()
		if pendingAdd {
			pendingAdd = false
			cancel()
		} else {
			cancelWait = cancel
		}
		waitMu.Unlock()
		note, err := conn.Conn().WaitForNotification(wctx)
		waitMu.Lock()
		cancelWait = nil
		waitMu.Unlock()
		interrupted := wctx.Err() != nil && ctx.Err() == nil
		cancel()
		if err != nil && !interrupted {
			return fail(err)
		}
		switch {
		case note == nil:
		case note.Channel == hbChannel:
			sentAt = time.Time{}
		default:
			n.signal(note.Channel, note.Payload)
		}
	}
}

// Pool returns the notification pool used by this Notifier (nil when n is nil).
func (n *Notifier) Pool() *pgxpool.Pool {
	if n == nil {
		return nil
	}
	return n.pool
}

// Ready 要求 LISTEN 已建立，且批量投递最近一次尝试成功。
func (n *Notifier) Ready() bool { return n.connected.Load() && n.relayReady.Load() }

// onConnected 在连接建立、已有订阅的频道都 LISTEN 之后调用。重连时全部键排队重查。
func (n *Notifier) onConnected(reconnect bool) {
	n.connected.Store(true)
	n.mu.Lock()
	defer n.mu.Unlock()
	n.generation++
	if !reconnect {
		return
	}
	n.pending = n.pending[:0]
	for k := range n.subs {
		n.pending = append(n.pending, k)
	}
}

// unlistened 返回有订阅者或已预热而当前连接尚未 LISTEN 的频道。
func (n *Notifier) unlistened() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []string
	for ch := range n.warmChannels {
		if _, ok := n.listening[ch]; !ok {
			n.listening[ch] = false
			out = append(out, ch)
		}
	}
	for _, set := range n.subs {
		for s := range set {
			if _, ok := n.listening[s.channel]; !ok {
				n.listening[s.channel] = false // 正在 LISTEN
				out = append(out, s.channel)
			}
			break
		}
	}
	return out
}

// markListening 记录频道已 LISTEN，并唤醒其订阅者重查：LISTEN 生效之前发出的通知收不到。
// 重连时不在这里唤醒，由 connected 排队分批重查，避免全部等待者同时查询。
func (n *Notifier) markListening(ch string, reconnecting bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.listening[ch] = true
	if reconnecting {
		return
	}
	for _, set := range n.subs {
		for s := range set {
			if s.channel != ch {
				break
			}
			wake(set, true)
			break
		}
	}
}

func (n *Notifier) signal(channel, payload string) {
	key, value := payload, uint64(0)
	if i := strings.LastIndexByte(payload, ':'); i >= 0 {
		if v, err := strconv.ParseUint(payload[i+1:], 10, 64); err == nil {
			key, value = payload[:i], v
		}
	}
	k := channel + "\x00" + key
	n.mu.Lock()
	defer n.mu.Unlock()
	if v, _ := n.latest.get(k); value > v {
		n.latest.put(k, value)
	}
	wake(n.subs[k], false)
}

// wake 唤醒订阅者；recheck 为 true 时要求它们以查询为准。
func wake(set map[*subscription]struct{}, recheck bool) {
	for s := range set {
		if recheck {
			s.recheck = true
		} else {
			s.notified = true
		}
		select {
		case s.ch <- struct{}{}:
		default:
		}
	}
}

// invalidate 在连接失效时清空缓存：之后的检查一律查询，直到新的通知到达。
func (n *Notifier) invalidate() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.latest.clear()
}
