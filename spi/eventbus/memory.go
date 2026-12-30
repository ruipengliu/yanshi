package eventbus

import (
	"context"
	"sync"
	"sync/atomic"
)

// MemBus is a zero-goroutine in-process EventBus suitable for single-process
// deployments, deterministic tests, and local development.
type MemBus struct {
	mu   sync.Mutex
	subs map[topicKey]map[chan struct{}]struct{}
	gen  atomic.Uint64
}

type topicKey struct {
	topic Topic
	key   string
}

// NewMemBus constructs an active in-process EventBus.
func NewMemBus() *MemBus {
	b := &MemBus{subs: make(map[topicKey]map[chan struct{}]struct{})}
	b.gen.Store(1)
	return b
}

// Publish wakes all local subscribers registered on (topic, key).
func (b *MemBus) Publish(_ context.Context, topic Topic, key string) error {
	if b == nil || key == "" {
		return nil
	}
	b.Notify(topic, key)
	return nil
}

// Notify is a non-error convenience helper for in-process emitters.
func (b *MemBus) Notify(topic Topic, key string) {
	if b == nil || key == "" {
		return
	}
	tk := topicKey{topic: topic, key: key}
	b.mu.Lock()
	defer b.mu.Unlock()
	for ch := range b.subs[tk] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// Subscribe registers a coalesced notification channel for (topic, key).
func (b *MemBus) Subscribe(topic Topic, key string) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	tk := topicKey{topic: topic, key: key}
	b.mu.Lock()
	if b.subs[tk] == nil {
		b.subs[tk] = make(map[chan struct{}]struct{})
	}
	b.subs[tk][ch] = struct{}{}
	b.mu.Unlock()
	var once sync.Once
	return ch, func() {
		once.Do(func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			delete(b.subs[tk], ch)
			if len(b.subs[tk]) == 0 {
				delete(b.subs, tk)
			}
		})
	}
}

// EnsureListening always succeeds synchronously for an in-process bus.
func (b *MemBus) EnsureListening(_ context.Context, topic Topic, key string) (<-chan struct{}, func(), bool) {
	if b == nil {
		return nil, func() {}, false
	}
	ch, cancel := b.Subscribe(topic, key)
	return ch, cancel, true
}

// Ready always returns true for an initialized MemBus.
func (b *MemBus) Ready() bool { return b != nil }

// Generation returns the current bus generation (incremented on Reset).
func (b *MemBus) Generation() uint64 {
	if b == nil {
		return 0
	}
	return b.gen.Load()
}

// BumpGeneration increments the generation counter (useful in tests simulating reconnects).
func (b *MemBus) BumpGeneration() uint64 {
	if b == nil {
		return 0
	}
	return b.gen.Add(1)
}
