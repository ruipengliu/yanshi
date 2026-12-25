// Package consenttest 是 consent.Store 的一致性套件。
package consenttest

import (
	"context"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/consent"
)

func Run(t *testing.T, fresh func(*testing.T) consent.Store) {
	t.Helper()
	t.Run("grant_withdraw_and_isolation", func(t *testing.T) {
		s := fresh(t)
		ctx := context.Background()
		now := time.Date(2026, 11, 19, 0, 0, 0, 0, time.UTC)
		get := func(bl, eu string, kind consent.Kind, want time.Time) {
			t.Helper()
			if got, err := s.Get(ctx, bl, eu, kind); err != nil || !got.Equal(want) {
				t.Fatalf("Get(%s, %s, %s) = %v, %v; want %v", bl, eu, kind, got, err, want)
			}
		}
		get("bl", "u", consent.Kind("health"), time.Time{})
		for _, k := range [][2]string{{"bl", "u"}, {"other", "u"}, {"bl", "other"}} {
			if err := s.Put(ctx, k[0], k[1], consent.Kind("health"), now); err != nil {
				t.Fatal(err)
			}
		}
		// 重复登记（重试、用户再次点同意）保留最初的同意时间。
		for range 2 {
			if err := s.Put(ctx, "bl", "u", consent.Kind("health"), now.Add(time.Hour)); err != nil {
				t.Fatal(err)
			}
		}
		get("bl", "u", consent.Kind("health"), now)
		// 类别相互独立，撤回一类时不能连带撤回其他类别。
		const extra consent.Kind = "finance:credit-report.v2"
		get("bl", "u", extra, time.Time{})
		if err := s.Put(ctx, "bl", "u", extra, now.Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := s.Delete(ctx, "bl", "u", consent.Kind("health")); err != nil {
				t.Fatal(err)
			}
		}
		get("bl", "u", consent.Kind("health"), time.Time{})
		get("other", "u", consent.Kind("health"), now)
		get("bl", "other", consent.Kind("health"), now)
		get("bl", "u", extra, now.Add(time.Hour))
		get("other", "u", extra, time.Time{})
		get("bl", "other", extra, time.Time{})
		// 撤回后重新同意是新的同意时间。
		if err := s.Put(ctx, "bl", "u", consent.Kind("health"), now.Add(2*time.Hour)); err != nil {
			t.Fatal(err)
		}
		get("bl", "u", consent.Kind("health"), now.Add(2*time.Hour))
		if err := s.Delete(ctx, "bl", "u", extra); err != nil {
			t.Fatal(err)
		}
		get("bl", "u", extra, time.Time{})
		get("bl", "u", consent.Kind("health"), now.Add(2*time.Hour))
	})
	t.Run("delete_end_user", func(t *testing.T) {
		s := fresh(t)
		ctx := context.Background()
		now := time.Date(2026, 11, 19, 0, 0, 0, 0, time.UTC)
		for _, k := range []struct {
			bl, eu string
			kind   consent.Kind
		}{{"bl", "u", consent.Kind("health")}, {"bl", "u", "future"}, {"other", "u", consent.Kind("health")}, {"bl", "v", consent.Kind("health")}} {
			if err := s.Put(ctx, k.bl, k.eu, k.kind, now); err != nil {
				t.Fatal(err)
			}
		}
		for range 2 {
			if err := s.DeleteEndUser(ctx, "bl", "u"); err != nil {
				t.Fatal(err)
			}
		}
		for _, k := range []struct {
			bl, eu string
			kind   consent.Kind
			kept   bool
		}{{"bl", "u", consent.Kind("health"), false}, {"bl", "u", "future", false}, {"other", "u", consent.Kind("health"), true}, {"bl", "v", consent.Kind("health"), true}} {
			got, err := s.Get(ctx, k.bl, k.eu, k.kind)
			if err != nil || got.IsZero() == k.kept {
				t.Fatalf("after DeleteEndUser, Get(%s, %s, %s) = %v, %v; kept %v", k.bl, k.eu, k.kind, got, err, k.kept)
			}
		}
	})
}
