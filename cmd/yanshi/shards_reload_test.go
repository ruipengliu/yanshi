package main

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestShardReloadErrorIncrementsReleaseReloadErrors(t *testing.T) {
	first, second := pgtest.Database(t), pgtest.Database(t)
	path := writeShardConfig(t, first, second)
	ctx := context.Background()
	if err := migrateShards(ctx, path); err != nil {
		t.Fatal(err)
	}

	prev := shardWatchInterval
	shardWatchInterval = 20 * time.Millisecond
	t.Cleanup(func() { shardWatchInterval = prev })

	st, closeAll, err := openShards(ctx, path, 1, false, clock.Real{}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer closeAll()
	origDigest := st.getRoutingDigest()

	readCounter := func() float64 {
		var m dto.Metric
		if err := metrics.ReleaseReloadErrors.WithLabelValues().Write(&m); err != nil {
			t.Fatal(err)
		}
		return m.GetCounter().GetValue()
	}
	before := readCounter()

	if err := os.WriteFile(path, []byte("{invalid-json"), 0600); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if readCounter() > before {
			if st.getRoutingDigest() != origDigest {
				t.Fatalf("routing digest changed after invalid reload: got %q want %q", st.getRoutingDigest(), origDigest)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("ReleaseReloadErrors did not increment: before=%v after=%v", before, readCounter())
}
