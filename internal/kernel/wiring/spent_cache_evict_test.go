package wiring

import (
	"fmt"
	"testing"
	"time"
)

func TestSpentCacheEvictsEarliestInsteadOfClearingAll(t *testing.T) {
	now := time.Unix(1700000000, 0)
	entries := make(map[spentKey]spentTotal, maxSpentCacheEntries)
	for i := range maxSpentCacheEntries {
		k := spentKey{Version: "1", Digest: "d", BusinessLine: "bl", EndUser: fmt.Sprintf("u-%d", i), From: now, To: now.Add(time.Hour)}
		entries[k] = spentTotal{Expires: now.Add(time.Duration(i+1) * time.Second), Value: int64(i)}
	}
	evictEarliestSpent(entries, spentEvictBatch)
	if got, want := len(entries), maxSpentCacheEntries-spentEvictBatch; got != want {
		t.Fatalf("entries len = %d, want %d", got, want)
	}
	if _, ok := entries[spentKey{Version: "1", Digest: "d", BusinessLine: "bl", EndUser: "u-0", From: now, To: now.Add(time.Hour)}]; ok {
		t.Fatal("earliest expiring entry u-0 was not evicted")
	}
	if _, ok := entries[spentKey{Version: "1", Digest: "d", BusinessLine: "bl", EndUser: fmt.Sprintf("u-%d", maxSpentCacheEntries-1), From: now, To: now.Add(time.Hour)}]; !ok {
		t.Fatal("freshest entry was evicted")
	}
}
