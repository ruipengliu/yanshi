// Package memorytest 是 memory.Store 与 memory.Grants 实现的一致性测试套件。
package memorytest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"yanshi/internal/agent/memory"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// sid 把测试用的短名变成带版本的 Session ID（ADR-0051）。
func sid(tok string) string { return "ses_v1_000_000_" + tok }

func sids(toks ...string) []string {
	out := make([]string, len(toks))
	for i, tok := range toks {
		out[i] = sid(tok)
	}
	return out
}

func mem(id, bl, eu string, c memory.Category, content, session string, at time.Time) *memory.Memory {
	return &memory.Memory{ID: id, BusinessLine: bl, EndUser: eu, Category: c, Content: content,
		SourceSession: sid(session), SourceCall: "call_" + id, CreatedAt: at, UpdatedAt: at}
}

func ids(ms []*memory.Memory) []string {
	out := make([]string, len(ms))
	for i, m := range ms {
		out[i] = m.ID
	}
	return out
}

func hitIDs(hits []memory.Hit) []string {
	out := make([]string, len(hits))
	for i, h := range hits {
		out[i] = h.ID
	}
	return out
}

func RunStore(t *testing.T, newStore func(t *testing.T) memory.Store) {
	t.Run("EndUserKeys", func(t *testing.T) { storeEndUserKeys(t, newStore(t)) })
	t.Run("SaveEndUserIDs", func(t *testing.T) { saveEndUserIDs(t, newStore(t)) })
	t.Run("SaveRetry", func(t *testing.T) { saveRetry(t, newStore(t)) })
	ctx := context.Background()
	all := []memory.Scope{{BusinessLine: "a"}, {BusinessLine: "b"}}

	t.Run("ListBySource", func(t *testing.T) {
		s := newStore(t)
		for _, m := range []*memory.Memory{
			mem("a", "a", "u", memory.Preference, "a", "s1", t0),
			mem("b", "a", "u", memory.Preference, "b", "s2", t0),
			mem("c", "b", "u", memory.Preference, "c", "s1", t0),
			mem("d", "a", "v", memory.Preference, "d", "s1", t0),
			mem("e", "a", "u", memory.Preference, "e", "s3", t0),
			mem("f", "a", "u", memory.Preference, "f", "s1", t0),
		} {
			if err := s.Put(ctx, m, nil); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Supersede(ctx, "u", "f", "a", t0); err != nil {
			t.Fatal(err)
		}
		expired := mem("g", "a", "u", memory.Plan, "g", "s1", t0)
		expired.ValidUntil = t0
		if err := s.Put(ctx, expired, nil); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			sources []string
			want    []string
		}{
			{nil, nil}, {sids("missing"), nil}, {sids("s1", "s2", "s1"), []string{"a", "b"}},
		} {
			got, err := s.ListBySource(ctx, "a", "u", tc.sources, t0)
			if err != nil || !slices.Equal(ids(got), tc.want) {
				t.Fatalf("sources = %v, %v", ids(got), err)
			}
		}
		if err := s.Delete(ctx, "u", "a"); err != nil {
			t.Fatal(err)
		}
		got, err := s.ListBySource(ctx, "a", "u", sids("s1", "s2"), t0)
		if err != nil || !slices.Equal(ids(got), []string{"b"}) {
			t.Fatalf("after deletion = %v, %v", ids(got), err)
		}
	})
	t.Run("PutGetOverwriteDelete", func(t *testing.T) {
		s := newStore(t)
		m := mem("m1", "a", "u", memory.Preference, "偏好简洁的回答", "s1", t0)
		if err := s.Put(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
		got, err := s.Get(ctx, "u", "m1")
		if err != nil || got.Content != m.Content || got.Category != memory.Preference || got.SourceSession != sid("s1") ||
			got.SourceCall != "call_m1" || !got.CreatedAt.Equal(t0) {
			t.Fatalf("get = %+v, %v", got, err)
		}
		m.Content = "偏好详细的回答"
		_ = s.Put(ctx, m, nil)
		if got, _ := s.Get(ctx, "u", "m1"); got.Content != "偏好详细的回答" {
			t.Fatalf("overwrite: %q", got.Content)
		}
		_ = s.Delete(ctx, "u", "m1")
		if _, err := s.Get(ctx, "u", "m1"); !errors.Is(err, memory.ErrNotFound) {
			t.Fatalf("after delete: %v", err)
		}
		if err := s.Delete(ctx, "u", "m1"); err != nil {
			t.Fatalf("delete is not idempotent: %v", err)
		}
	})

	t.Run("ListRespectsScopesAndOrder", func(t *testing.T) {
		s := newStore(t)
		_ = s.Put(ctx, mem("a1", "a", "u", memory.Preference, "x", "s", t0), nil)
		_ = s.Put(ctx, mem("a2", "a", "u", memory.Relationship, "y", "s", t0.Add(time.Minute)), nil)
		_ = s.Put(ctx, mem("b1", "b", "u", memory.Preference, "z", "s", t0.Add(2*time.Minute)), nil)
		_ = s.Put(ctx, mem("b2", "b", "u", memory.Relationship, "w", "s", t0.Add(3*time.Minute)), nil)
		_ = s.Put(ctx, mem("other", "a", "v", memory.Preference, "q", "s", t0), nil)
		got, _ := s.List(ctx, "u", all, t0, 10)
		if !slices.Equal(ids(got), []string{"b2", "b1", "a2", "a1"}) {
			t.Fatalf("all scopes = %v", ids(got))
		}
		limited := []memory.Scope{{BusinessLine: "a"}, {BusinessLine: "b", Categories: []memory.Category{memory.Preference}}}
		got, _ = s.List(ctx, "u", limited, t0, 10)
		if !slices.Equal(ids(got), []string{"b1", "a2", "a1"}) {
			t.Fatalf("category-limited scope = %v", ids(got))
		}
		got, _ = s.List(ctx, "u", all, t0, 2)
		if len(got) != 2 {
			t.Fatalf("limit: %d", len(got))
		}
		if n, _ := s.Count(ctx, "a", "u", t0); n != 2 {
			t.Fatalf("count = %d", n)
		}
	})

	t.Run("NearestUsesSameModelOnly", func(t *testing.T) {
		s := newStore(t)
		put := func(id string, v []float32, model string) {
			if err := s.Put(ctx, mem(id, "a", "u", memory.Interest, id, "s", t0), &memory.Vector{Model: model, Values: v}); err != nil {
				t.Fatal(err)
			}
		}
		put("close", []float32{1, 0.1, 0}, "m1")
		put("far", []float32{0, 1, 0}, "m1")
		put("mid", []float32{1, 1, 0}, "m1")
		put("othermodel", []float32{1, 0, 0}, "m2")
		_ = s.Put(ctx, mem("novec", "a", "u", memory.Interest, "novec", "s", t0), nil)
		hits, err := s.Nearest(ctx, "u", all, t0, memory.Vector{Model: "m1", Values: []float32{1, 0, 0}}, 10)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, h := range hits {
			got = append(got, h.ID)
		}
		if !slices.Equal(got, []string{"close", "mid", "far"}) {
			t.Fatalf("nearest = %v", got)
		}
		if hits[0].Score < 0.99 || hits[2].Score > 0.01 {
			t.Fatalf("scores = %v, %v", hits[0].Score, hits[2].Score)
		}
	})

	// 失效（被取代）与过期的不参与计数与查询，以 Everything 查询时仍在（历史）；Purge 只删除各自超过期限的历史。
	t.Run("SupersededAndExpired", func(t *testing.T) {
		s := newStore(t)
		day := 24 * time.Hour
		vec := &memory.Vector{Model: "m1", Values: []float32{1, 0}}
		_ = s.Put(ctx, mem("old", "a", "u", memory.Profile, "住北京", "s", t0), vec)
		_ = s.Put(ctx, mem("new", "a", "u", memory.Profile, "住上海", "s", t0.Add(time.Minute)), vec)
		plan := mem("plan", "a", "u", memory.Plan, "周三出差", "s", t0)
		plan.ValidUntil = t0.Add(2 * day)
		_ = s.Put(ctx, plan, vec)
		if err := s.Supersede(ctx, "u", "old", "new", t0.Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
		_ = s.Supersede(ctx, "u", "missing", "new", t0) // 不存在时不报错
		if got, _ := s.Get(ctx, "u", "old"); got.SupersededBy != "new" || !got.SupersededAt.Equal(t0.Add(time.Hour)) {
			t.Fatalf("superseded = %+v", got)
		}
		if got, _ := s.Get(ctx, "u", "plan"); !got.ValidUntil.Equal(t0.Add(2 * day)) {
			t.Fatalf("valid until = %v", got.ValidUntil)
		}
		at := t0.Add(3 * day) // 计划已过期
		check := func(name string, got []string, want ...string) {
			t.Helper()
			slices.Sort(got)
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Fatalf("%s = %v, want %v", name, got, want)
			}
		}
		list, _ := s.List(ctx, "u", all, at, 10)
		check("valid", ids(list), "new")
		list, _ = s.List(ctx, "u", all, t0.Add(day), 10)
		check("valid before expiry", ids(list), "new", "plan")
		list, _ = s.List(ctx, "u", all, memory.Everything, 10)
		check("history", ids(list), "old", "new", "plan")
		hits, _ := s.Nearest(ctx, "u", all, at, memory.Vector{Model: "m1", Values: []float32{1, 0}}, 10)
		check("nearest valid", hitIDs(hits), "new")
		hits, _ = s.Nearest(ctx, "u", all, memory.Everything, memory.Vector{Model: "m1", Values: []float32{1, 0}}, 10)
		check("nearest history", hitIDs(hits), "old", "new", "plan")
		if n, _ := s.Count(ctx, "a", "u", at); n != 1 {
			t.Fatalf("count = %d", n)
		}
		// 失效的在 t0+1h 之后、过期的在 t0+2d 之后才算超过期限。
		_ = s.Purge(ctx, "a", "u", t0, t0.Add(day))
		list, _ = s.List(ctx, "u", all, memory.Everything, 10)
		check("purge before deadlines", ids(list), "old", "new", "plan")
		_ = s.Purge(ctx, "a", "u", t0.Add(2*time.Hour), t0.Add(3*day))
		list, _ = s.List(ctx, "u", all, memory.Everything, 10)
		check("purge after deadlines", ids(list), "new")
	})

	t.Run("DeleteBySessionAndEndUser", func(t *testing.T) {
		s := newStore(t)
		_ = s.Put(ctx, mem("x1", "a", "u", memory.Plan, "p", "s1", t0), &memory.Vector{Model: "m", Values: []float32{1}})
		_ = s.Put(ctx, mem("x2", "a", "u", memory.Plan, "p", "s2", t0), nil)
		_ = s.Put(ctx, mem("x3", "b", "u", memory.Plan, "p", "s3", t0), nil)
		_ = s.Put(ctx, mem("x4", "a", "v", memory.Plan, "p", "s4", t0), nil)
		_ = s.DeleteSession(ctx, sid("s1"))
		if _, err := s.Get(ctx, "u", "x1"); !errors.Is(err, memory.ErrNotFound) {
			t.Fatal("memory of deleted session remains")
		}
		_ = s.DeleteEndUser(ctx, "a", "u")
		for id, want := range map[string]bool{"x2": false, "x3": true, "x4": true} {
			endUser := "u"
			if id == "x4" {
				endUser = "v"
			}
			_, err := s.Get(ctx, endUser, id)
			if (err == nil) != want {
				t.Errorf("%s present = %v, want %v", id, err == nil, want)
			}
		}
	})
}

func RunAccess(t *testing.T, newStore func(t *testing.T) memory.Store) {
	ctx := context.Background()
	t.Run("RecordListAndDeleteWithMemory", func(t *testing.T) {
		s := newStore(t)
		_ = s.Put(ctx, mem("m1", "a", "u", memory.Preference, "x", "s1", t0), nil)
		_ = s.Put(ctx, mem("m2", "a", "u", memory.Preference, "y", "s1", t0), nil)
		acc := func(id, reader string, at time.Time) memory.Access {
			return memory.Access{MemoryID: id, Owner: "a", EndUser: "u", Reader: reader, SessionID: sid("sr"), RunID: "r", At: at}
		}
		err := s.RecordAccess(ctx, []memory.Access{acc("m1", "a", t0), acc("m1", "b", t0.Add(time.Minute)), acc("m2", "b", t0.Add(2*time.Minute)),
			acc("missing", "b", t0)})
		if err != nil {
			t.Fatal(err)
		}
		got, _ := s.Accesses(ctx, "u", "a", t0.Add(30*time.Second), 10)
		if len(got) != 2 || got[0].MemoryID != "m2" || got[1].Reader != "b" || !got[0].At.Equal(t0.Add(2*time.Minute)) {
			t.Fatalf("accesses = %+v", got)
		}
		_ = s.Delete(ctx, "u", "m1")
		if got, _ := s.Accesses(ctx, "u", "a", t0, 10); len(got) != 1 || got[0].MemoryID != "m2" {
			t.Fatalf("after deleting m1: %+v", got)
		}
		_ = s.DeleteSession(ctx, sid("s1"))
		if got, _ := s.Accesses(ctx, "u", "a", t0, 10); len(got) != 0 {
			t.Fatalf("accesses outlived their memory: %+v", got)
		}
	})
	t.Run("InternalReadIsolationAndEndUserDeletion", func(t *testing.T) {
		s := newStore(t)
		for _, m := range []*memory.Memory{
			mem("owner", "a", "u", memory.Preference, "x", "s1", t0),
			mem("other", "b", "u", memory.Preference, "y", "s2", t0),
		} {
			if err := s.Put(ctx, m, nil); err != nil {
				t.Fatal(err)
			}
		}
		a := memory.Access{MemoryID: "owner", Owner: "a", EndUser: "u", Reader: "b", SessionID: sid("sr"), RunID: "r", At: t0, InternalRead: true}
		other := a
		other.MemoryID, other.Owner = "other", "b"
		wrong := a
		wrong.EndUser = "other"
		if err := s.RecordAccess(ctx, []memory.Access{a, other, wrong}); err != nil {
			t.Fatal(err)
		}
		if got, err := s.Accesses(ctx, "u", "a", t0, 10); err != nil || len(got) != 0 {
			t.Fatalf("内部审计进入最终召回：%+v，%v", got, err)
		}
		if got, err := s.InternalAccesses(ctx, "u", "a", t0, 10); err != nil || !slices.Equal(got, []memory.Access{a}) {
			t.Fatalf("内部审计：%+v，%v", got, err)
		}
		if got, err := s.InternalAccesses(ctx, wrong.EndUser, "a", t0, 10); err != nil || len(got) != 0 {
			t.Fatalf("内部审计错归用户：%+v，%v", got, err)
		}
		if err := s.DeleteEndUser(ctx, "a", "u"); err != nil {
			t.Fatal(err)
		}
		if got, err := s.InternalAccesses(ctx, "u", "a", t0, 10); err != nil || len(got) != 0 {
			t.Fatalf("注销后内部审计残留：%+v，%v", got, err)
		}
		if got, err := s.InternalAccesses(ctx, "u", "b", t0, 10); err != nil || !slices.Equal(got, []memory.Access{other}) {
			t.Fatalf("注销错删其他业务线审计：%+v，%v", got, err)
		}
	})
}

func RunGrants(t *testing.T, newGrants func(t *testing.T) memory.Grants) {
	t.Run("EndUserKeys", func(t *testing.T) { grantEndUserKeys(t, newGrants(t)) })
	ctx := context.Background()
	t.Run("CreateRevokeList", func(t *testing.T) {
		g := newGrants(t)
		for i, to := range []string{"b", "c"} {
			if err := g.Create(ctx, &memory.Grant{ID: fmt.Sprintf("g%d", i), EndUser: "u", From: "a", To: to,
				Categories: []memory.Category{memory.Preference, memory.Interest}, CreatedAt: t0.Add(time.Duration(i) * time.Minute),
				ExpiresAt: t0.Add(time.Hour)}); err != nil {
				t.Fatal(err)
			}
		}
		_ = g.Create(ctx, &memory.Grant{ID: "other", EndUser: "v", From: "a", To: "b", Categories: []memory.Category{memory.Plan}, CreatedAt: t0})
		got, err := g.Get(ctx, "u", "g0")
		if err != nil || got.To != "b" || !slices.Equal(got.Categories, []memory.Category{memory.Preference, memory.Interest}) ||
			!got.ExpiresAt.Equal(t0.Add(time.Hour)) || !got.RevokedAt.IsZero() {
			t.Fatalf("get = %+v, %v", got, err)
		}
		_ = g.Revoke(ctx, "u", "g0", t0.Add(10*time.Minute))
		_ = g.Revoke(ctx, "u", "g0", t0.Add(20*time.Minute)) // 已撤销：不变
		if got, _ := g.Get(ctx, "u", "g0"); !got.RevokedAt.Equal(t0.Add(10*time.Minute)) || got.ActiveAt(t0.Add(11*time.Minute)) {
			t.Fatalf("revoked = %+v", got)
		}
		list, _ := g.List(ctx, "u", "a")
		if len(list) != 2 || list[0].ID != "g1" {
			t.Fatalf("list = %d, first %s", len(list), list[0].ID)
		}
		if r, _ := g.ToReader(ctx, "u", "b"); len(r) != 1 || r[0].ID != "g0" {
			t.Fatalf("to reader = %v", r)
		}
		if _, err := g.Get(ctx, "u", "nope"); !errors.Is(err, memory.ErrNotFound) {
			t.Fatalf("missing: %v", err)
		}
	})

	t.Run("DeleteBusinessLine", func(t *testing.T) {
		g := newGrants(t)
		_ = g.Create(ctx, &memory.Grant{ID: "ab", EndUser: "u", From: "a", To: "b", Categories: []memory.Category{memory.Plan}, CreatedAt: t0})
		_ = g.Create(ctx, &memory.Grant{ID: "ca", EndUser: "u", From: "c", To: "a", Categories: []memory.Category{memory.Plan}, CreatedAt: t0})
		_ = g.Create(ctx, &memory.Grant{ID: "bc", EndUser: "u", From: "b", To: "c", Categories: []memory.Category{memory.Plan}, CreatedAt: t0})
		_ = g.DeleteBusinessLine(ctx, "u", "a")
		for id, want := range map[string]bool{"ab": false, "ca": false, "bc": true} {
			_, err := g.Get(ctx, "u", id)
			if (err == nil) != want {
				t.Errorf("%s present = %v, want %v", id, err == nil, want)
			}
		}
	})
}
