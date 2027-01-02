package lifecycle

import (
	"testing"
	"time"
)

func TestRetentionArchiveValidation(t *testing.T) {
	valid := Retention{
		ArchiveAfterIdle:  time.Hour,
		CloseAfterIdle:    2 * time.Hour,
		ArchiveAfterClose: 24 * time.Hour,
		DeleteAfterClose:  72 * time.Hour,
		ArchiveHotTail:    50,
	}
	if !valid.HasArchive() {
		t.Fatal("expected HasArchive() = true")
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("unexpected validation error: %v", err)
	}

	cases := []struct {
		name string
		ret  Retention
	}{
		{"negative archive_after_idle", Retention{ArchiveAfterIdle: -time.Second}},
		{"negative archive_after_close", Retention{ArchiveAfterClose: -time.Second}},
		{"negative archive_hot_tail", Retention{ArchiveHotTail: -1}},
		{"archive_after_close >= delete_after_close", Retention{ArchiveAfterClose: time.Hour, DeleteAfterClose: time.Hour}},
		{"archive_after_idle >= close_after_idle", Retention{ArchiveAfterIdle: time.Hour, CloseAfterIdle: time.Hour}},
		{"target override invalid", Retention{Targets: map[string]Retention{"fast": {ArchiveAfterClose: 2 * time.Hour, DeleteAfterClose: time.Hour}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.ret.Validate(); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
	if (Retention{}).HasArchive() {
		t.Fatal("empty retention reported HasArchive() = true")
	}
}
