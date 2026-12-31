package wiring

import (
	"context"
	"sync"

	"github.com/ruipengliu/yanshi/internal/kernel/policy"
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

func (s Stores) authorityWatcher() policy.AuthorityWatcher {
	if s.AuthorityWatch != nil {
		return s.AuthorityWatch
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
