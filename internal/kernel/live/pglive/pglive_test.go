package pglive

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/livebus"
)

func TestEncodeAndReassembleSingleAndMultiPart(t *testing.T) {
	now := time.Now()
	r := newReassembler()

	// Single-frame fast path
	small := livebus.Delta{
		SessionID:  "ses_1",
		ExecID:     "exec_1",
		ExecEpoch:  2,
		Generation: 1,
		ChunkSeq:   3,
		Text:       "hello 世界",
	}
	frames, err := encodeFrames("origin-a", 1, small)
	if err != nil {
		t.Fatalf("encodeFrames small failed: %v", err)
	}
	if len(frames) != 1 {
		t.Fatalf("expected 1 frame, got %d", len(frames))
	}
	if _, ok := r.accept("origin-a", frames[0], now); ok {
		t.Fatal("expected self-origin notification to be ignored")
	}
	got, ok := r.accept("origin-b", frames[0], now)
	if !ok || got.Text != small.Text || got.ChunkSeq != small.ChunkSeq || got.SessionID != small.SessionID {
		t.Fatalf("unexpected decoded delta: ok=%v got=%+v", ok, got)
	}

	// Multi-part UTF-8 payload exceeding single PG NOTIFY limit
	largeText := strings.Repeat("你好世界-yanshi-", 900)
	large := livebus.Delta{
		SessionID:  "ses_2",
		ExecID:     "exec_2",
		ExecEpoch:  1,
		Generation: 4,
		ChunkSeq:   9,
		Text:       largeText,
		Reasoning:  strings.Repeat("think ", 400),
	}
	frames, err = encodeFrames("origin-a", 2, large)
	if err != nil {
		t.Fatalf("encodeFrames large failed: %v", err)
	}
	if len(frames) < 2 {
		t.Fatalf("expected multi-part frames, got %d", len(frames))
	}
	for i, f := range frames {
		if len(f) > maxNotifyBytes {
			t.Fatalf("frame %d exceeds PG NOTIFY budget: %d > %d", i, len(f), maxNotifyBytes)
		}
		got, ok := r.accept("origin-b", f, now)
		if i < len(frames)-1 {
			if ok {
				t.Fatalf("unexpected early reassembly at part %d", i)
			}
			continue
		}
		if !ok || got.Text != large.Text || got.Reasoning != large.Reasoning || got.ChunkSeq != large.ChunkSeq {
			t.Fatalf("multi-part reassembly mismatch: ok=%v textLen=%d wantLen=%d", ok, len(got.Text), len(large.Text))
		}
	}
}

func TestCrossInstancePGNotifyRelay(t *testing.T) {
	pool, _ := pgtest.Fresh(t)
	ctx := context.Background()

	localA := live.NewMemBus()
	localB := live.NewMemBus()

	busA, err := New(ctx, Config{Pool: pool, ListenPool: pool, Local: localA, Shards: 2, Origin: "worker-a"})
	if err != nil {
		t.Fatalf("New busA failed: %v", err)
	}
	defer func() { _ = busA.Close(ctx) }()

	busB, err := New(ctx, Config{Pool: pool, ListenPool: pool, Local: localB, Shards: 2, Origin: "gateway-b"})
	if err != nil {
		t.Fatalf("New busB failed: %v", err)
	}
	defer func() { _ = busB.Close(ctx) }()

	chB, cancelB := busB.Subscribe("ses_cross_1")
	defer cancelB()

	// 等待 LISTEN 建立完成后再发送，避免竞争。
	deadline := time.Now().Add(3 * time.Second)
	var seq uint64
	for time.Now().Before(deadline) {
		seq++
		busA.Publish(livebus.Delta{
			SessionID:  "ses_cross_1",
			ExecID:     "exec_1",
			ExecEpoch:  1,
			Generation: 1,
			ChunkSeq:   seq,
			Text:       "chunk",
		})
		select {
		case got := <-chB:
			if got.SessionID != "ses_cross_1" || got.Text != "chunk" {
				t.Fatalf("unexpected delta on busB: %+v", got)
			}
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
	t.Fatal("timed out waiting for cross-instance delta via pg-live")
}
