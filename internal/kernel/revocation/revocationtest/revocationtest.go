// Package revocationtest 为每种后端校验同一套权威撤回语义。
package revocationtest

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
)

func Run(t *testing.T, newStore func(*testing.T) revocation.Store) {
	t.Helper()
	s := newStore(t)
	ctx := context.Background()
	now := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	key := revocation.Key{BusinessLine: "bl", EndUser: "eu", Kind: "artifact", ID: "source"}
	row := revocation.Record{Key: key, SessionID: "ses_v1_000_000_source", MinValidEpoch: 3, RevokedAt: now, UpdatedAt: now, Reason: "erased"}
	checker := revocation.Checker{Store: s}
	check := func(bl, eu string, epoch uint64, want bool) {
		t.Helper()
		got, reason, err := checker.CheckAuthoritative(ctx, bl, eu, []summary.SourceVersion{{Kind: key.Kind, ID: key.ID, Epoch: epoch}})
		if got != want || err != nil || (got && reason != row.Reason) {
			t.Fatalf("check epoch %d = %v, %q, %v; want %v", epoch, got, reason, err, want)
		}
	}
	check("bl", "eu", 1, false)
	got, err := s.Revoke(ctx, row)
	if got != row || err != nil {
		t.Fatalf("revoke = %+v, %v", got, err)
	}
	check("bl", "eu", 1, true)
	check("bl", "eu", 3, false)
	check("other", "eu", 1, false)
	check("bl", "other", 1, false)
	lower := row
	lower.MinValidEpoch, lower.Reason = 2, "stale"
	if got, err := s.Revoke(ctx, lower); got != row || err != nil {
		t.Fatalf("lower epoch changed current record: %+v, %v", got, err)
	}
	row.MinValidEpoch = math.MaxInt64
	if _, err := s.Revoke(ctx, row); err != nil {
		t.Fatal(err)
	}
	check("bl", "eu", math.MaxInt64, true)
	if err := s.DeleteSessionForEndUser(ctx, key.EndUser, row.SessionID); err != nil {
		t.Fatal(err)
	}
	if exists, err := s.HasSessionForEndUser(ctx, key.EndUser, row.SessionID); exists || err != nil {
		t.Fatalf("session residue = %v, %v", exists, err)
	}
	// 不绑定 session_id 的删会话屏障（例如 example.session）在物理删会话后必须继续存活。
	sessKey := revocation.Key{BusinessLine: "bl", EndUser: "eu", Kind: "example.session", ID: "sess-a"}
	sessBarrier := revocation.Record{Key: sessKey, SessionID: "", MinValidEpoch: math.MaxInt64, RevokedAt: now, UpdatedAt: now, Reason: "session_deleted"}
	if _, err := s.Revoke(ctx, sessBarrier); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteSessionForEndUser(ctx, sessKey.EndUser, "sess-a"); err != nil {
		t.Fatal(err)
	}
	if _, found, err := s.Get(ctx, sessKey); err != nil || !found {
		t.Fatalf("unbound session barrier deleted prematurely: found=%v err=%v", found, err)
	}
	if revoked, reason, err := checker.CheckAuthoritative(ctx, "bl", "eu", []summary.SourceVersion{{Kind: sessKey.Kind, ID: sessKey.ID, Epoch: 1}}); err != nil || !revoked || reason != "session_deleted" {
		t.Fatalf("unbound session barrier check = %v, %q, %v; want true", revoked, reason, err)
	}
	// 不同种类与标识必须成对匹配；同一个来源出现在不同版本时逐次判断。
	live := summary.SourceVersion{Kind: key.Kind, ID: key.ID, Epoch: 3}
	old := summary.SourceVersion{Kind: key.Kind, ID: key.ID, Epoch: 1}
	removed := summary.SourceVersion{Kind: sessKey.Kind, ID: sessKey.ID}
	row.MinValidEpoch = 3
	row.SessionID = ""
	if _, err := s.Revoke(ctx, row); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		sources []summary.SourceVersion
		reason  string
	}{
		{nil, ""},
		{[]summary.SourceVersion{live}, ""},
		{[]summary.SourceVersion{{Kind: key.Kind, ID: sessKey.ID}, {Kind: sessKey.Kind, ID: key.ID}}, ""},
		{[]summary.SourceVersion{live, old, removed}, "erased"},
		{[]summary.SourceVersion{live, removed, old}, "session_deleted"},
	} {
		if revoked, reason, err := checker.CheckAuthoritative(ctx, "bl", "eu", tc.sources); err != nil || revoked != (tc.reason != "") || reason != tc.reason {
			t.Errorf("ordered batch = %t, %q, %v; want reason %q", revoked, reason, err, tc.reason)
		}
	}
	if exists, err := s.HasEndUser(ctx, key.BusinessLine, key.EndUser); !exists || err != nil {
		t.Fatalf("user row exists = %v, %v", exists, err)
	}
	if err := s.DeleteEndUser(ctx, key.BusinessLine, key.EndUser); err != nil {
		t.Fatal(err)
	}
	if exists, err := s.HasEndUser(ctx, key.BusinessLine, key.EndUser); exists || err != nil {
		t.Fatalf("account residue = %v, %v", exists, err)
	}
}
