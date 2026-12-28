package grant_test

import (
	"errors"
	"slices"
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

func TestListRechecksDomainAndDeletionWithoutLosingHistory(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	domains := map[string]string{"a": "shared", "b": "shared", "c": "shared"}
	a := &grant.Authority{
		Store: grant.NewMemStore(), Clock: clk, IDs: ids.Sequential("g"),
		Deletions: lifecycle.NewMemDeletions(),
		IdentityDomain: func(line string) (string, bool) {
			d, ok := domains[line]
			return d, ok
		},
	}
	create := func(from, to string) *grant.Grant {
		t.Helper()
		g, err := a.Create(ctx, "u", from, to, nil, clk.Now().Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	outgoing, incoming, unrelated := create("a", "b"), create("b", "a"), create("c", "a")
	check := func(line string, want ...*grant.Grant) {
		t.Helper()
		got, err := a.List(ctx, line, "u")
		if err != nil || len(got) != len(want) {
			t.Fatalf("List(%s) = %v, %v, want %d grants", line, got, err, len(want))
		}
		for _, g := range want {
			if !slices.ContainsFunc(got, func(item *grant.Grant) bool { return item.ID == g.ID }) {
				t.Fatalf("List(%s) missing %s", line, g.ID)
			}
		}
	}
	check("a", outgoing, incoming, unrelated)
	if err := a.Revoke(ctx, "a", "u", outgoing.ID); err != nil {
		t.Fatal(err)
	}
	check("b", outgoing, incoming)
	clk.Advance(time.Hour)
	check("b", outgoing, incoming)
	domains["b"] = "moved"
	check("a", unrelated)
	check("b")
	domains["b"] = "shared"
	_, err := a.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
		BusinessLine: "b", EndUser: "u", RequestID: "delete", RequestedAt: clk.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}
	check("a", unrelated)
	check("b")
	a.Deletions = nil
	check("a", outgoing, incoming, unrelated)
}

func TestNilIdentityDomainFailsClosed(t *testing.T) {
	ctx := t.Context()
	store := grant.NewMemStore()
	if err := store.Create(ctx, &grant.Grant{ID: "g1", EndUser: "u", From: "a", To: "b", CreatedAt: time.Unix(1700000000, 0)}); err != nil {
		t.Fatal(err)
	}
	a := &grant.Authority{Store: store}
	if _, err := a.Create(ctx, "u", "a", "b", nil, time.Time{}); !errors.Is(err, grant.ErrDenied) {
		t.Fatalf("expected ErrDenied on Create with nil IdentityDomain, got %v", err)
	}
	if got, err := a.List(ctx, "a", "u"); err != nil || len(got) != 0 {
		t.Fatalf("expected empty List with nil IdentityDomain, got %v, %v", got, err)
	}
	if got, err := a.ActiveForReader(ctx, "u", "b"); err != nil || len(got) != 0 {
		t.Fatalf("expected empty ActiveForReader with nil IdentityDomain, got %v, %v", got, err)
	}
}
