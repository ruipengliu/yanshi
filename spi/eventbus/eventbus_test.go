package eventbus

import (
	"context"
	"testing"
)

func TestMemBusPublishSubscribeAndGeneration(t *testing.T) {
	b := NewMemBus()
	if !b.Ready() {
		t.Fatal("MemBus must be ready")
	}
	if b.Generation() != 1 {
		t.Fatalf("got generation %d, want 1", b.Generation())
	}
	ch, cancel, trusted := b.EnsureListening(context.Background(), TopicAuthority, "ses:s1")
	if !trusted {
		t.Fatal("MemBus EnsureListening must return trusted=true")
	}
	defer cancel()

	if err := b.Publish(context.Background(), TopicAuthority, "ses:s1"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	select {
	case <-ch:
	default:
		t.Fatal("expected signal on channel")
	}
	// Coalescing: multiple publishes must not block.
	b.Notify(TopicAuthority, "ses:s1")
	b.Notify(TopicAuthority, "ses:s1")
	select {
	case <-ch:
	default:
		t.Fatal("expected coalesced signal")
	}
	// Cancel must be idempotent.
	cancel()
	cancel()
	b.Notify(TopicAuthority, "ses:s1")
	select {
	case <-ch:
		t.Fatal("unexpected signal after cancel")
	default:
	}

	if got := b.bumpGeneration(); got != 2 || b.Generation() != 2 {
		t.Fatalf("generation after bump = %d", got)
	}
	if k1, k2 := EventTopicKey("s1"), EventTopicKey("s2"); len(k1) != 64 || k1 == k2 {
		t.Fatalf("unexpected EventTopicKey: %q vs %q", k1, k2)
	}
}
