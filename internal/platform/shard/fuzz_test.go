package shard_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func FuzzSlotParsingAndLocator(f *testing.F) {
	seeds := []string{
		"ses_v1_000_000_abc",
		"ses_v1_vvv_001_xyz",
		"obj_v1_010_token-1",
		"usr_v1_00a_id_2",
		"ses_v2_000_000_abc",
		"ses_000_000_abc",
		"",
		"ses_v1_zzz_000_abc",
		"ses_v1_000_",
		"ses_v1_000_000_",
		"中文_用户_123",
	}
	for _, s := range seeds {
		f.Add(s)
	}

	loc := shard.DefaultLocator()

	f.Fuzz(func(t *testing.T, s string) {
		slot := shard.Hash(s)
		if slot < 0 || slot >= shard.SlotCount {
			t.Fatalf("Hash(%q) out of range: %d", s, slot)
		}
		if slot2 := shard.Hash(s); slot2 != slot {
			t.Fatalf("Hash(%q) not deterministic: %d != %d", s, slot, slot2)
		}

		if got, err := shard.SlotOf(s); err == nil {
			if got < 0 || got >= shard.SlotCount {
				t.Fatalf("SlotOf(%q) out of range: %d", s, got)
			}
		}
		if got, err := shard.SessionSlotOf(s); err == nil {
			if got < 0 || got >= shard.SlotCount {
				t.Fatalf("SessionSlotOf(%q) out of range: %d", s, got)
			}
		}
		if got, err := shard.EndUserSlotOfSession(s); err == nil {
			if got < 0 || got >= shard.SlotCount {
				t.Fatalf("EndUserSlotOfSession(%q) out of range: %d", s, got)
			}
		}

		// 默认单库定位器必须将合法 EndUser 稳定路由到分片 0，且对未知/损坏对象 ID 不崩溃。
		if s != "" {
			if id, err := loc.Locate(shard.Target{Kind: shard.EndUser, Key: s}); err != nil || id != 0 {
				t.Fatalf("DefaultLocator.Locate(EndUser, %q) = (%d, %v), want (0, nil)", s, id, err)
			}
		}
		if id, err := loc.Locate(shard.Target{Kind: shard.SessionData, Key: s}); err == nil && id != 0 {
			t.Fatalf("DefaultLocator.Locate(SessionData, %q) = %d, want 0", s, id)
		}
		if id, err := loc.Locate(shard.Target{Kind: shard.Object, Key: s}); err == nil && id != 0 {
			t.Fatalf("DefaultLocator.Locate(Object, %q) = %d, want 0", s, id)
		}
		if _, err := loc.Locate(shard.Target{Kind: shard.Kind("invalid"), Key: s}); err == nil {
			t.Fatalf("expected error for invalid target kind")
		}
	})
}
