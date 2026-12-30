package wiring

import (
	"context"
	"sync"

	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/spi/eventbus"
)

type busSpec struct {
	topic eventbus.Topic
	key   string
}

func watchEventBusTopics(ctx context.Context, bus eventbus.Bus, specs ...busSpec) policy.AuthorityWatch {
	if bus == nil || len(specs) == 0 {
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
		ch, stop, ok := bus.EnsureListening(ctx, sp.topic, sp.key)
		if !ok {
			cleanup()
			return untrustedWatch()
		}
		chans = append(chans, ch)
		stops = append(stops, stop)
	}
	startGen := bus.Generation()
	var once sync.Once
	return policy.AuthorityWatch{
		Poll: func() bool {
			if !bus.Ready() || bus.Generation() != startGen {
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
	if s.EventBus != nil {
		return watchEventBusTopics(ctx, s.EventBus,
			busSpec{topic: eventbus.TopicDeletions, key: sid},
			busSpec{topic: eventbus.TopicAuthority, key: "ses:" + sid},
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
	if s.EventBus != nil {
		return watchEventBusTopics(ctx, s.EventBus,
			busSpec{topic: eventbus.TopicAuthority, key: "eu:" + eu},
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
	if s.EventBus == nil {
		return nil
	}
	return func(ctx context.Context, sid, eu string) policy.AuthorityWatch {
		if sid == "" {
			return untrustedWatch()
		}
		specs := []busSpec{
			{topic: eventbus.TopicDeletions, key: sid},
			{topic: eventbus.TopicAuthority, key: "ses:" + sid},
		}
		if eu != "" {
			specs = append(specs, busSpec{topic: eventbus.TopicAuthority, key: "eu:" + eu})
		}
		return watchEventBusTopics(ctx, s.EventBus, specs...)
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
	if s.WatchSessionEvents != nil {
		return s.WatchSessionEvents(ctx, sid, throughSeq)
	}
	if s.EventBus != nil {
		return watchEventBusTopics(ctx, s.EventBus,
			busSpec{topic: eventbus.TopicEvents, key: eventbus.EventTopicKey(sid)},
		)
	}
	return untrustedWatch()
}
