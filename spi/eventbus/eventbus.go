// Package eventbus defines the public control-plane invalidation and wakeup
// notification bus SPI for Yanshi.
//
// Notifications are advisory hints ("state may have changed") rather than a
// durability layer: subscribers re-read authoritative state when woken or when
// a reconnect generation changes. Built-in implementations include an
// in-process memory bus and a PostgreSQL LISTEN/NOTIFY bus; external modules
// can register Redis Pub/Sub, company MQ, or other notification buses.
package eventbus

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"

	"github.com/ruipengliu/yanshi/spi"
)

// Topic identifies a control-plane notification channel.
type Topic string

const (
	// TopicEvents signals new events appended to a session log (key = EventTopicKey(sessionID)).
	TopicEvents Topic = "events"
	// TopicInbox signals node inbox changes.
	TopicInbox Topic = "inbox"
	// TopicOutbox signals outbox rows appended for a business line.
	TopicOutbox Topic = "outbox"
	// TopicWork signals workqueue items becoming ready.
	TopicWork Topic = "work"
	// TopicPresence signals session call-presence changes.
	TopicPresence Topic = "presence"
	// TopicDeletions signals session deletion tombstones (key = sessionID).
	TopicDeletions Topic = "deletions"
	// TopicModelStreams signals active model stream lease/cancel changes.
	TopicModelStreams Topic = "model_streams"
	// TopicAuthority signals revocation, consent, or artifact-block changes
	// (key = "ses:<sessionID>" or "eu:<endUser>").
	TopicAuthority Topic = "authority"
)

// EventTopicKey returns the opaque hashed topic key used for TopicEvents so
// raw session IDs do not appear verbatim on shared pub/sub channels.
func EventTopicKey(sessionID string) string {
	sum := sha256.Sum256([]byte(sessionID))
	return hex.EncodeToString(sum[:])
}

// Bus is the control-plane advisory notification bus contract.
type Bus interface {
	// Publish broadcasts an advisory notification for (topic, key).
	Publish(ctx context.Context, topic Topic, key string) error

	// Subscribe registers a coalesced (capacity-1) notification channel for (topic, key).
	// Calling cancel unregisters the subscriber and is safe to invoke multiple times.
	Subscribe(topic Topic, key string) (ch <-chan struct{}, cancel func())

	// EnsureListening subscribes to (topic, key) and confirms that the underlying
	// transport is actively subscribed before returning trusted=true.
	// When trusted is false, callers must fail closed and re-verify authoritative storage.
	EnsureListening(ctx context.Context, topic Topic, key string) (ch <-chan struct{}, cancel func(), trusted bool)

	// Ready reports whether the bus transport is currently healthy and receiving notifications.
	Ready() bool

	// Generation returns a monotonic generation counter incremented whenever the
	// bus reconnects or resynchronizes, allowing subscribers to detect missed hints.
	Generation() uint64
}

// OpenOptions carries runtime dependencies passed to a Bus Factory.
type OpenOptions struct {
	Logger *slog.Logger
}

// Factory constructs an EventBus from YAML v2 strategy configuration.
type Factory func(ctx context.Context, cfg spi.RawConfig, opts OpenOptions) (Bus, error)
