package wiring

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sync"

	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// memAuthorityWatch 为内存存储提供零 goroutine 的权威变更推送信号。
type memAuthorityWatch struct {
	mu   sync.Mutex
	subs map[string]map[chan struct{}]struct{}
}

func newMemAuthorityWatch() *memAuthorityWatch {
	return &memAuthorityWatch{subs: map[string]map[chan struct{}]struct{}{}}
}

func (w *memAuthorityWatch) notifyKey(k string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for ch := range w.subs[k] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (w *memAuthorityWatch) notifySession(sid string) {
	if sid != "" {
		w.notifyKey("ses:" + sid)
	}
}

func (w *memAuthorityWatch) notifyEndUser(eu string) {
	if eu != "" {
		w.notifyKey("eu:" + eu)
	}
}

func (w *memAuthorityWatch) subscribeKeys(keys ...string) policy.AuthorityWatch {
	ch := make(chan struct{}, 1)
	w.mu.Lock()
	for _, k := range keys {
		if w.subs[k] == nil {
			w.subs[k] = map[chan struct{}]struct{}{}
		}
		w.subs[k][ch] = struct{}{}
	}
	w.mu.Unlock()
	var once sync.Once
	return policy.AuthorityWatch{
		Poll: func() bool {
			select {
			case <-ch:
				return true
			default:
				return false
			}
		},
		Stop: func() {
			once.Do(func() {
				w.mu.Lock()
				defer w.mu.Unlock()
				for _, k := range keys {
					delete(w.subs[k], ch)
					if len(w.subs[k]) == 0 {
						delete(w.subs, k)
					}
				}
			})
		},
		Trusted: true,
	}
}

type subSpec struct {
	topic pg.Topic
	key   string
}

func watchPGTopics(ctx context.Context, n *pg.Notifier, specs ...subSpec) policy.AuthorityWatch {
	if n == nil || len(specs) == 0 {
		return untrustedWatch()
	}
	chans := make([]<-chan struct{}, 0, len(specs))
	stops := make([]func(), 0, len(specs))
	cleanup := func() {
		for _, stop := range stops {
			stop()
		}
	}
	for _, sp := range specs {
		ch, stop, ok := n.EnsureListening(ctx, sp.topic, sp.key)
		if !ok {
			cleanup()
			return untrustedWatch()
		}
		chans = append(chans, ch)
		stops = append(stops, stop)
	}
	startGen := n.Generation()
	var once sync.Once
	return policy.AuthorityWatch{
		Poll: func() bool {
			if !n.Ready() || n.Generation() != startGen {
				return true
			}
			dirty := false
			for _, ch := range chans {
				select {
				case <-ch:
					dirty = true
				default:
				}
			}
			return dirty
		},
		Stop:    func() { once.Do(cleanup) },
		Trusted: true,
	}
}

func untrustedWatch() policy.AuthorityWatch {
	return policy.AuthorityWatch{Stop: func() {}}
}

func combineWatches(watches ...policy.AuthorityWatch) policy.AuthorityWatch {
	if len(watches) == 0 {
		return untrustedWatch()
	}
	for _, w := range watches {
		if !w.Trusted {
			for _, x := range watches {
				if x.Stop != nil {
					x.Stop()
				}
			}
			return untrustedWatch()
		}
	}
	var once sync.Once
	return policy.AuthorityWatch{
		Poll: func() bool {
			dirty := false
			for _, w := range watches {
				if w.Poll != nil && w.Poll() {
					dirty = true
				}
			}
			return dirty
		},
		Stop: func() {
			once.Do(func() {
				for _, w := range watches {
					if w.Stop != nil {
						w.Stop()
					}
				}
			})
		},
		Trusted: true,
	}
}

func (s Stores) watchSession(ctx context.Context, sid string) policy.AuthorityWatch {
	if s.AuthorityWatch != nil {
		return s.AuthorityWatch(ctx, sid, "")
	}
	if s.memWatch != nil {
		return s.memWatch.subscribeKeys("ses:" + sid)
	}
	if s.pgNotifier != nil {
		return watchPGTopics(ctx, s.pgNotifier,
			subSpec{topic: pg.TopicDeletions, key: sid},
			subSpec{topic: pg.TopicAuthority, key: "ses:" + sid},
		)
	}
	return untrustedWatch()
}

func (s Stores) watchEndUser(ctx context.Context, eu string) policy.AuthorityWatch {
	if eu == "" {
		return policy.AuthorityWatch{Poll: func() bool { return false }, Stop: func() {}, Trusted: true}
	}
	if s.AuthorityWatch != nil {
		return s.AuthorityWatch(ctx, "", eu)
	}
	if s.memWatch != nil {
		return s.memWatch.subscribeKeys("eu:" + eu)
	}
	if s.pgNotifier != nil {
		return watchPGTopics(ctx, s.pgNotifier,
			subSpec{topic: pg.TopicAuthority, key: "eu:" + eu},
		)
	}
	return untrustedWatch()
}

func (s Stores) authorityWatcher() policy.AuthorityWatcher {
	if s.AuthorityWatch != nil {
		return s.AuthorityWatch
	}
	if s.shards != nil {
		return s.shards.authorityWatcher()
	}
	if s.memWatch == nil && s.pgNotifier == nil {
		return nil
	}
	return func(ctx context.Context, sid, eu string) policy.AuthorityWatch {
		if sid == "" {
			return untrustedWatch()
		}
		if s.memWatch != nil {
			keys := []string{"ses:" + sid}
			if eu != "" {
				keys = append(keys, "eu:"+eu)
			}
			return s.memWatch.subscribeKeys(keys...)
		}
		specs := []subSpec{
			{topic: pg.TopicDeletions, key: sid},
			{topic: pg.TopicAuthority, key: "ses:" + sid},
		}
		if eu != "" {
			specs = append(specs, subSpec{topic: pg.TopicAuthority, key: "eu:" + eu})
		}
		return watchPGTopics(ctx, s.pgNotifier, specs...)
	}
}

func (r *storeRouter) authorityWatcher() policy.AuthorityWatcher {
	return func(ctx context.Context, sid, eu string) policy.AuthorityWatch {
		if sid == "" {
			return untrustedWatch()
		}
		sesStore, err := r.pick(ctx, shard.SessionData, sid)
		if err != nil {
			return untrustedWatch()
		}
		if eu == "" {
			return sesStore.watchSession(ctx, sid)
		}
		euStore, err := r.pick(ctx, shard.EndUser, eu)
		if err != nil {
			return untrustedWatch()
		}
		if sesStore == euStore {
			return sesStore.authorityWatcher()(ctx, sid, eu)
		}
		return combineWatches(sesStore.watchSession(ctx, sid), euStore.watchEndUser(ctx, eu))
	}
}

func eventTopicKey(sid string) string {
	sum := sha256.Sum256([]byte(sid))
	return hex.EncodeToString(sum[:])
}

func (s Stores) watchSessionEvents(ctx context.Context, sid string, throughSeq uint64) policy.AuthorityWatch {
	if sid == "" {
		return untrustedWatch()
	}
	if s.shards != nil {
		sesStore, err := s.shards.pick(ctx, shard.SessionData, sid)
		if err != nil {
			return untrustedWatch()
		}
		return sesStore.watchSessionEvents(ctx, sid, throughSeq)
	}
	if s.memWatch != nil && s.Log != nil {
		// 内存日志 Read 仅做内存查表，用于同步感知流期间的新事件追加（换代、关闭、插话等）。
		log := s.Log
		return policy.AuthorityWatch{
			Poll: func() bool {
				events, err := log.Read(context.Background(), sid, throughSeq, 1)
				return err != nil || len(events) > 0
			},
			Stop:    func() {},
			Trusted: true,
		}
	}
	if s.pgNotifier != nil {
		return watchPGTopics(ctx, s.pgNotifier,
			subSpec{topic: pg.TopicEvents, key: eventTopicKey(sid)},
		)
	}
	return untrustedWatch()
}

