package usage_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"yanshi/internal/usage"
)

func TestLoopMeterUsesSteps(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pricing.yaml")
	if err := os.WriteFile(path, []byte("currency: CNY\nloops:\n  xinli:\n    per_step: 0.00025\n"), 0600); err != nil {
		t.Fatal(err)
	}
	prices, err := usage.LoadPriceList(path)
	if err != nil {
		t.Fatal(err)
	}
	store := usage.NewMem()
	meter := &usage.Meter{Store: store, Prices: prices}
	now := time.Date(2026, 10, 25, 0, 0, 0, 0, time.UTC)
	meter.Loop(context.Background(), usage.Scope{BusinessLine: "bl", EndUser: "u"}, "e1", "day@1", "xinli", now)
	rows, err := store.Report(context.Background(), usage.Query{BusinessLine: "bl", From: now, To: now.Add(time.Hour), GroupBy: usage.ByModel})
	if err != nil || len(rows) != 1 || rows[0].Key != "loop/xinli" || rows[0].LoopSteps != 1 || rows[0].Cost != 250 || rows[0].InputTokens != 0 || rows[0].OutputTokens != 0 {
		t.Fatalf("loop usage=%+v err=%v", rows, err)
	}
}
