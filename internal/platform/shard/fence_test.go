package shard

import (
	"errors"
	"testing"
)

func TestSlotFencesAndAtomicLocator(t *testing.T) {
	data := []byte(`{
		"version": "v1",
		"table": {
			"shards": [0, 1],
			"ranges": [{"first": 0, "last": 511, "shard": 0}, {"first": 512, "last": 1023, "shard": 1}],
			"fences": [{"first": 0, "last": 63, "state": "fenced"}]
		}
	}`)
	loc, err := ParseDeployment(data)
	if err != nil {
		t.Fatal(err)
	}
	id, slot, state, err := loc.LocateSlot(Target{Kind: SessionData, Key: "ses_v1_000_000_abc"})
	if err != nil || id != 0 || slot != 0 || state != SlotFenced {
		t.Fatalf("LocateSlot = (%d, %d, %q, %v)", id, slot, state, err)
	}
	if _, err := loc.Locate(Target{Kind: SessionData, Key: "ses_v1_000_000_abc"}); !errors.Is(err, ErrSlotFenced) || !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Locate fenced = %v, want ErrSlotFenced/ErrUnavailable", err)
	}
	al := NewAtomicLocator(loc, []int{0, 1})
	moved, err := ParseDeployment([]byte(`{
		"version": "v2",
		"table": {
			"shards": [0, 1],
			"ranges": [{"first": 0, "last": 63, "shard": 1}, {"first": 64, "last": 511, "shard": 0}, {"first": 512, "last": 1023, "shard": 1}]
		}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := al.Swap(moved); err != nil {
		t.Fatal(err)
	}
	got, err := al.Load().Locate(Target{Kind: SessionData, Key: "ses_v1_000_000_abc"})
	if err != nil || got != 1 {
		t.Fatalf("after Swap Locate = (%d, %v), want (1, nil)", got, err)
	}
	bad, err := ParseDeployment([]byte(`{
		"version": "v3",
		"table": {"shards": [0, 2], "ranges": [{"first": 0, "last": 511, "shard": 0}, {"first": 512, "last": 1023, "shard": 2}]}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := al.Swap(bad); err == nil {
		t.Fatal("expected error swapping to unassembled shard 2")
	}
}
