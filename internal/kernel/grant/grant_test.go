package grant_test

import (
	"errors"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/grant"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

func TestAuthorityIdentityDomainAndRevocation(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	domains := map[string]string{
		"line_a": "corp-id",
		"line_b": "corp-id",
		"line_c": "other-id",
		"solo":   "",
	}
	auth := &grant.Authority{
		Store:     grant.NewMemStore(),
		Deletions: lifecycle.NewMemDeletions(),
		Clock:     clk,
		IDs:       ids.Sequential("g"),
		IdentityDomain: func(bl string) (string, bool) {
			d, ok := domains[bl]
			return d, ok
		},
	}

	if _, err := auth.Create(ctx, "u1", "line_a", "line_c", []grant.Scope{"docs.claims"}, time.Time{}); !errors.Is(err, grant.ErrDenied) {
		t.Fatalf("cross-domain grant should be denied, got %v", err)
	}
	if _, err := auth.Create(ctx, "u1", "solo", "line_a", []grant.Scope{"docs.claims"}, time.Time{}); !errors.Is(err, grant.ErrDenied) {
		t.Fatalf("exclusive-domain grant should be denied, got %v", err)
	}
	g, err := auth.Create(ctx, "u1", "line_a", "line_b", []grant.Scope{"docs.claims", "profile"}, clk.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	active, err := auth.ActiveForReader(ctx, "u1", "line_b")
	if err != nil || len(active) != 1 || active[0].ID != g.ID || !active[0].AllowsScope("docs.claims") || active[0].AllowsScope("other") {
		t.Fatalf("ActiveForReader = %+v, %v", active, err)
	}
	if err := auth.Revoke(ctx, "line_c", "u1", g.ID); !errors.Is(err, grant.ErrNotFound) {
		t.Fatalf("unrelated line should not revoke grant, got %v", err)
	}
	if err := auth.Revoke(ctx, "line_a", "u1", g.ID); err != nil {
		t.Fatal(err)
	}
	active, err = auth.ActiveForReader(ctx, "u1", "line_b")
	if err != nil || len(active) != 0 {
		t.Fatalf("expected revoked grant to be inactive, got %+v, %v", active, err)
	}
}
