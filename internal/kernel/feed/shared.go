package feed

import (
	"context"
	"errors"
	"sync"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// Hub 是本进程各 Session 的共享事件流：同一 Session 的本地订阅者共用一个读者，它等待日志
// 前进、读一次新事件，再分发给每个订阅者。订阅数增加不增加日志的等待与读取；读者随第一个订阅者开始、随最后
// 一个离开而结束。
type Hub struct {
	Log    eventlog.Log
	Tracer *tracing.Tracer

	mu       sync.Mutex
	sessions map[string]*shared
}

type shared struct {
	// refs 由 h.mu 保护，包含已取得读者、正在等候加入 subs 的订阅者。
	refs int
	mu   sync.Mutex
	done chan struct{}
	subs map[*follower]struct{}
	stop context.CancelFunc
}

// follower 是一个订阅者在共享流上的位置：读者把新事件成批送到 batches；缓冲已满时丢弃这一批、通知 lagged，
// 订阅者自己从日志补读（慢订阅者不拖慢其他订阅者，也不丢事件）。
type follower struct {
	batches chan []*v2.Event
	lagged  chan struct{}
}

const followerBuffer = 64

// join 加入 Session 的共享流，此后读到的新事件都送到返回的 follower。没有读者时以 after 为起点创建一个。
func (h *Hub) join(id string, after uint64) (*follower, func()) {
	f := &follower{batches: make(chan []*v2.Event, followerBuffer), lagged: make(chan struct{}, 1)}
	h.mu.Lock()
	if h.sessions == nil {
		h.sessions = map[string]*shared{}
	}
	sh := h.sessions[id]
	if sh == nil {
		ctx, cancel := context.WithCancel(context.Background())
		sh = &shared{refs: 1, done: make(chan struct{}), subs: map[*follower]struct{}{f: {}}, stop: cancel}
		h.sessions[id] = sh
		h.mu.Unlock()
		go h.read(ctx, id, after, sh)
	} else {
		sh.refs++
		h.mu.Unlock()
		sh.mu.Lock()
		sh.subs[f] = struct{}{}
		sh.mu.Unlock()
	}
	return f, func() {
		sh.mu.Lock()
		_, joined := sh.subs[f]
		delete(sh.subs, f)
		sh.mu.Unlock()
		if !joined {
			return
		}

		h.mu.Lock()
		sh.refs--
		last := sh.refs == 0
		if last {
			delete(h.sessions, id)
		}
		h.mu.Unlock()
		if last {
			sh.stop()
			<-sh.done
		}
	}
}

// read 是 Session 的读者。等待或读取出错（如数据库短暂不可用）时退避后从同一位置重试。
func (h *Hub) read(ctx context.Context, id string, pos uint64, sh *shared) {
	defer close(sh.done)
	backoff := waitRetryMin
	for ctx.Err() == nil {
		head, err := h.Log.Wait(ctx, id, pos)
		var events []*v2.Event
		if err == nil && head > pos && ctx.Err() == nil {
			events, err = eventlog.ReadAll(ctx, h.Log, id, pos)
		}
		if errors.Is(err, eventlog.ErrInvalidPage) && head > pos {
			// 共享批次不完整时只通知补读。订阅者仍以自己的已交付水位从权威日志取回整页。
			pos = head
			sh.publish(nil)
			continue
		}
		// 删除后缓存的通知可能仍指向旧水位。空读时也要退避，不能跳过尚未读到的事件。
		if err != nil || len(events) == 0 || events[len(events)-1].GetSeq() <= pos {
			backoff = waitRetry(ctx, backoff)
			continue
		}
		backoff = waitRetryMin
		pos = events[len(events)-1].GetSeq()
		sh.publish(events)
	}
}

func (sh *shared) publish(events []*v2.Event) {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	for f := range sh.subs {
		if len(events) > 0 {
			select {
			case f.batches <- events:
				continue
			default:
			}
		}
		select {
		case f.lagged <- struct{}{}:
		default:
		}
	}
}

// readers 返回正在运行的读者数（测试用）。
func (h *Hub) readers() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.sessions)
}
