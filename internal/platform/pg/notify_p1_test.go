package pg_test

import (
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestNotifierOversizedKeyAndPipelinedListen(t *testing.T) {
	ctx := t.Context()
	pool, n := pgtest.Fresh(t)
	deadline := time.Now().Add(5 * time.Second)
	for !n.Ready() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !n.Ready() {
		t.Fatal("notifier not ready")
	}

	// 验证超过 7900 字节的键在订阅索引与 SafeNotifyPayload 负载之间严格一致并能唤醒等待者。
	longKey := strings.Repeat("长键", 1500)
	if len(longKey) < 8500 {
		t.Fatalf("expected long key >= 8500 bytes, got %d", len(longKey))
	}
	payload := pg.SafeNotifyPayload(longKey + ":42")
	ch, cancel := n.Subscribe(pg.TopicOutbox, longKey)
	defer cancel()
	listenDeadline := time.Now().Add(5 * time.Second)
	chanName := n.Channel(pg.TopicOutbox, longKey)
	for !n.Listening(chanName) && time.Now().Before(listenDeadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !n.Listening(chanName) {
		t.Fatalf("channel %q not listening", chanName)
	}
	select {
	case <-ch:
	default:
	}
	if _, err := pool.Exec(ctx, `SELECT pg_notify($1, $2)`, chanName, payload); err != nil {
		t.Fatal(err)
	}
	waitDeadline := time.Now().Add(3 * time.Second)
	for {
		if v, ok := n.Latest(pg.TopicOutbox, longKey); ok && v == 42 {
			break
		}
		rem := time.Until(waitDeadline)
		if rem <= 0 {
			v, ok := n.Latest(pg.TopicOutbox, longKey)
			t.Fatalf("Latest = (%d, %v), want (42, true)", v, ok)
		}
		select {
		case <-ch:
		case <-time.After(min(rem, 50*time.Millisecond)):
		}
	}

	// 验证并发订阅多个分片频道能经由批处理 LISTEN 快速生效。
	var stops []func()
	var channels []string
	for i := range 16 {
		k := "pipe-" + string(rune('a'+i))
		_, stop := n.Subscribe(pg.TopicEvents, k)
		stops = append(stops, stop)
		channels = append(channels, n.Channel(pg.TopicEvents, k))
	}
	defer func() {
		for _, stop := range stops {
			stop()
		}
	}()
	pDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(pDeadline) {
		all := true
		for _, c := range channels {
			if !n.Listening(c) {
				all = false
				break
			}
		}
		if all {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("pipelined LISTEN did not listen on all channels in time")
}
