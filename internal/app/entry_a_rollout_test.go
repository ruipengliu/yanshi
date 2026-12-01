package app_test

import (
	"testing"

	"yanshi/internal/app"
	"yanshi/internal/runtime"
)

func TestEntryARolloutStableBuckets(t *testing.T) {
	for _, sample := range []struct {
		line   string
		user   string
		bucket uint8
	}{{"a", "u1", 75}, {"a", "u2", 52}, {"b", "u1", 10}, {"b", "u2", 31}} {
		for _, pct := range []uint8{sample.bucket, sample.bucket + 1} {
			config := app.EntryARollout{sample.line: pct}
			want := runtime.EntryALegacy
			if pct > sample.bucket {
				want = runtime.EntryAStandard
			}
			for range 2 {
				if got := config.SelectImplementation(sample.line, sample.user); got != want {
					t.Errorf("%s/%s at %d = %s, want %s", sample.line, sample.user, pct, got, want)
				}
			}
		}
	}
}
