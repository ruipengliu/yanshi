package pg

import (
	"context"
	"errors"
	"net"
	"time"
)

// subscription 是一个订阅者。recheck 表示它被校准或重连后的重查唤醒：应以查询为准，而不是缓存的通知值。
type subscription struct {
	key      string
	channel  string
	ch       chan struct{}
	recheck  bool
	notified bool
}

func (n *Notifier) subscribe(topic Topic, key string) *subscription {
	channel := n.Channel(topic, key)
	s := &subscription{key: channel + "\x00" + SafeNotifyKey(key), channel: channel, ch: make(chan struct{}, 1)}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.subs[s.key] == nil {
		n.subs[s.key] = map[*subscription]struct{}{}
	}
	n.subs[s.key][s] = struct{}{}
	if !n.inRing[s.key] {
		n.inRing[s.key] = true
		n.ring = append(n.ring, s.key)
	}
	if _, ok := n.listening[channel]; !ok {
		select {
		case n.added <- struct{}{}:
		default:
		}
	}
	return s
}

func (n *Notifier) unsubscribe(s *subscription) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.subs[s.key], s)
	if len(n.subs[s.key]) == 0 {
		delete(n.subs, s.key)
	}
}

// takeRecheck 返回并清除订阅者的重查标记。
func (n *Notifier) takeRecheck(s *subscription) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	r := s.recheck
	s.recheck = false
	return r
}

// awaitListening 等到订阅的频道 LISTEN 生效（至多 listenWait）：之前的检查可能漏掉检查与 LISTEN 之间的通知，
// 生效时还要再查一次，不如等生效后再查。监听循环没有运行时（单元测试）不等。
func (n *Notifier) awaitListening(ctx context.Context, s *subscription) {
	if !n.running.Load() {
		return
	}
	n.mu.Lock()
	ok := n.listening[s.channel]
	n.mu.Unlock()
	if ok {
		return
	}
	t := time.NewTimer(listenWait)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-s.ch:
		// 生效时的唤醒带有重查标记，留给等待循环处理。
	case <-t.C:
	}
}

// Subscribe 订阅 (topic, key) 的通知；返回的通道容量为 1，多次通知会合并。
func (n *Notifier) Subscribe(topic Topic, key string) (<-chan struct{}, func()) {
	s := n.subscribe(topic, key)
	return s.ch, func() { n.unsubscribe(s) }
}

// EnsureListening 订阅 (topic, key) 并确认当前连接已完成该频道的 LISTEN。
// 若 Notifier 未就绪或短时内未能确认 LISTEN，返回 trusted=false 并自动退订。
func (n *Notifier) EnsureListening(ctx context.Context, topic Topic, key string) (<-chan struct{}, func(), bool) {
	if n == nil || !n.running.Load() || !n.connected.Load() {
		return nil, func() {}, false
	}
	s := n.subscribe(topic, key)
	confirm := func() (<-chan struct{}, func(), bool) {
		n.mu.Lock()
		ok := n.connected.Load() && n.listening[s.channel]
		if ok {
			s.recheck = false
			if !s.notified {
				select {
				case <-s.ch:
				default:
				}
			}
		}
		n.mu.Unlock()
		if !ok {
			return nil, nil, false
		}
		return s.ch, func() { n.unsubscribe(s) }, true
	}
	if ch, stop, ok := confirm(); ok {
		return ch, stop, true
	}
	t := time.NewTimer(100 * time.Millisecond)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-s.ch:
	case <-t.C:
	}
	if ch, stop, ok := confirm(); ok {
		return ch, stop, true
	}
	n.unsubscribe(s)
	return nil, func() {}, false
}

// waitQuery 避免在监听就绪前调用方已离开时再访问数据库。
// 驱动的读写超时可能先于上下文定时器返回。仅在等待已截止或被取消时补充原因，
// 用 Join 保留底层错误，避免将更短的网络超时误判成调用方超时。
func waitQuery[T any](ctx context.Context, query func(context.Context) (T, error)) (T, error) {
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, err
	}
	value, err := query(ctx)
	if err == nil {
		return value, nil
	}
	cause := ctx.Err()
	if cause == nil {
		if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
			cause = context.DeadlineExceeded
		}
	}
	if cause != nil && !errors.Is(err, cause) {
		if timeout, ok := errors.AsType[net.Error](err); ok && timeout.Timeout() {
			return value, errors.Join(cause, err)
		}
	}
	return value, err
}

// WaitAbove 阻塞直到 (topic, key) 的值大于 after，返回该值。有缓存的通知值时直接使用；
// 只有缓存缺失（尚无带值的通知、连接重建、缓存淘汰）或被唤醒重查时才调用 query 查询。
func (n *Notifier) WaitAbove(ctx context.Context, topic Topic, key string, after uint64, query func(context.Context) (uint64, error)) (uint64, error) {
	s := n.subscribe(topic, key)
	defer n.unsubscribe(s)
	n.awaitListening(ctx, s)
	for {
		v, ok := uint64(0), false
		if !n.takeRecheck(s) {
			v, ok = n.Latest(topic, key)
		}
		if !ok {
			var err error
			if v, err = waitQuery(ctx, query); err != nil {
				return 0, err
			}
		}
		if v > after {
			return v, nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-s.ch:
		}
	}
}

// Latest 返回本次连接期间收到的 (topic, key) 的最新值；没有时 ok 为 false。
func (n *Notifier) Latest(topic Topic, key string) (uint64, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.latest.get(n.Channel(topic, key) + "\x00" + SafeNotifyKey(key))
}

// WarmTopic 在单分片模式下预先登记 topic 频道以便监听循环建立连接后即 LISTEN，
// 配合 NoteCommitted 避免本地提交后等待异步 NOTIFY 到达。
func (n *Notifier) WarmTopic(topic Topic) {
	if n == nil || n.shards > 1 {
		return
	}
	n.warmChannel(n.Channel(topic, ""))
}

// WarmChannel 预先登记 (topic, key) 所在分片频道以便监听循环尽快 LISTEN。
func (n *Notifier) WarmChannel(topic Topic, key string) {
	if n == nil {
		return
	}
	n.warmChannel(n.Channel(topic, key))
}

func (n *Notifier) warmChannel(ch string) {
	n.mu.Lock()
	n.warmChannels[ch] = true
	_, listening := n.listening[ch]
	n.mu.Unlock()
	if !listening {
		select {
		case n.added <- struct{}{}:
		default:
		}
	}
}

// NoteCommitted 在事务提交成功后更新已处于 LISTEN 状态的频道缓存，
// 消除本地提交完成与异步 NOTIFY 到达之间的竞态窗口；未 LISTEN 时不写入缓存。
func (n *Notifier) NoteCommitted(topic Topic, key string, value uint64) {
	if n == nil || value == 0 || !n.running.Load() {
		return
	}
	select {
	case n.committed <- struct{}{}:
	default:
	}
	ch := n.Channel(topic, key)
	k := ch + "\x00" + SafeNotifyKey(key)
	n.mu.Lock()
	if n.connected.Load() && n.listening[ch] {
		if cur, _ := n.latest.get(k); value > cur {
			n.latest.put(k, value)
			wake(n.subs[k], false)
		}
	}
	n.mu.Unlock()
}

// SignalLocal 在事务提交成功后立即唤醒本进程内已订阅 (topic, key) 的等待者（如 TopicWork 空闲 Worker），
// 并主动触发后台 event_notifications 中继，避免本地提交等待中继轮询周期。
func (n *Notifier) SignalLocal(topic Topic, key string) {
	if n == nil || !n.running.Load() {
		return
	}
	select {
	case n.committed <- struct{}{}:
	default:
	}
	ch := n.Channel(topic, key)
	k := ch + "\x00" + SafeNotifyKey(key)
	n.mu.Lock()
	if subs := n.subs[k]; len(subs) > 0 {
		wake(subs, false)
	}
	n.mu.Unlock()
}

// WaitFor 在 check 返回 true 前阻塞：先订阅、等 LISTEN 生效再检查，避免检查与订阅之间的通知丢失；
// 每次通知、重查与校准时重新检查。
func (n *Notifier) WaitFor(ctx context.Context, topic Topic, key string, check func(context.Context) (bool, error)) error {
	s := n.subscribe(topic, key)
	defer n.unsubscribe(s)
	n.awaitListening(ctx, s)
	for {
		n.takeRecheck(s)
		done, err := waitQuery(ctx, check)
		if err != nil || done {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.ch:
		}
	}
}

// WaitForNotification 把同键通知作为重读信号，即使版本已删除或重置为原值也会返回。
// 初次订阅、重连和周期校准仍查询当前状态。
func (n *Notifier) WaitForNotification(ctx context.Context, topic Topic, key string, check func(context.Context) (bool, error)) error {
	s := n.subscribe(topic, key)
	defer n.unsubscribe(s)
	n.awaitListening(ctx, s)
	for {
		n.mu.Lock()
		notified := s.notified
		n.mu.Unlock()
		if notified {
			return nil
		}
		done, err := waitQuery(ctx, check)
		if err != nil || done {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.ch:
		}
	}
}
