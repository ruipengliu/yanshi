package pg

import (
	"context"
	"errors"

	"github.com/ruipengliu/yanshi/spi/eventbus"
)

// NotifierEventBus adapts *pg.Notifier to the public spi/eventbus.Bus contract.
type NotifierEventBus struct {
	Notifier *Notifier
}

// NewEventBus wraps a *pg.Notifier as an spi/eventbus.Bus. Returns nil if n is nil.
func NewEventBus(n *Notifier) eventbus.Bus {
	if n == nil {
		return nil
	}
	return NotifierEventBus{Notifier: n}
}

func mapEventBusTopic(t eventbus.Topic) (Topic, bool) {
	switch t {
	case eventbus.TopicEvents:
		return TopicEvents, true
	case eventbus.TopicInbox:
		return TopicInbox, true
	case eventbus.TopicOutbox:
		return TopicOutbox, true
	case eventbus.TopicWork:
		return TopicWork, true
	case eventbus.TopicPresence:
		return TopicPresence, true
	case eventbus.TopicDeletions:
		return TopicDeletions, true
	case eventbus.TopicModelStreams:
		return TopicModelStreams, true
	case eventbus.TopicAuthority:
		return TopicAuthority, true
	default:
		return "", false
	}
}

// Publish broadcasts a local advisory signal for (topic, key). Durable PG writes
// still publish cross-process NOTIFY payloads inside their SQL transactions.
func (b NotifierEventBus) Publish(_ context.Context, topic eventbus.Topic, key string) error {
	if b.Notifier == nil {
		return errors.New("pg: nil notifier")
	}
	pgTopic, ok := mapEventBusTopic(topic)
	if !ok {
		return errors.New("pg: unknown eventbus topic")
	}
	b.Notifier.SignalLocal(pgTopic, key)
	return nil
}

// Subscribe registers a coalesced notification channel on *pg.Notifier.
func (b NotifierEventBus) Subscribe(topic eventbus.Topic, key string) (<-chan struct{}, func()) {
	if b.Notifier == nil {
		return nil, func() {}
	}
	pgTopic, ok := mapEventBusTopic(topic)
	if !ok {
		return nil, func() {}
	}
	return b.Notifier.Subscribe(pgTopic, key)
}

// EnsureListening confirms LISTEN is active for (topic, key) on the PG connection.
func (b NotifierEventBus) EnsureListening(ctx context.Context, topic eventbus.Topic, key string) (<-chan struct{}, func(), bool) {
	if b.Notifier == nil {
		return nil, func() {}, false
	}
	pgTopic, ok := mapEventBusTopic(topic)
	if !ok {
		return nil, func() {}, false
	}
	return b.Notifier.EnsureListening(ctx, pgTopic, key)
}

// Ready reports whether the PG LISTEN connection is healthy.
func (b NotifierEventBus) Ready() bool {
	return b.Notifier != nil && b.Notifier.Ready()
}

// Generation returns the PG LISTEN reconnect generation.
func (b NotifierEventBus) Generation() uint64 {
	if b.Notifier == nil {
		return 0
	}
	return b.Notifier.Generation()
}
