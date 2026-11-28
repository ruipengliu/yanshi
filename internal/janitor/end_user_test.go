package janitor_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"yanshi/internal/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/httpapi"
	"yanshi/internal/lifecycle"
	"yanshi/internal/memory"
	"yanshi/internal/node"
	"yanshi/internal/notify"
	"yanshi/internal/service"
	"yanshi/internal/usage"
)

func writeEndUserData(t *testing.T, ctx context.Context, s app.Stores, at time.Time, id string) {
	t.Helper()
	_, _, err := s.Dir.Register(ctx, node.Info{NodeID: "node-" + id, Scope: node.Scope{BusinessLine: "bl", EndUser: "u"}, Label: "desktop"})
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{
		s.Memories.Put(ctx, &memory.Memory{ID: "memory-" + id, BusinessLine: "bl", EndUser: "u", Category: "preference", Content: "偏好", CreatedAt: at, UpdatedAt: at}, nil),
		s.Memories.RecordAccess(ctx, []memory.Access{{MemoryID: "memory-" + id, Owner: "bl", EndUser: "u", Reader: "other", At: at}}),
		s.Grants.Create(ctx, &memory.Grant{ID: "out-" + id, EndUser: "u", From: "bl", To: "other", Categories: []memory.Category{"preference"}, CreatedAt: at}),
		s.Grants.Create(ctx, &memory.Grant{ID: "in-" + id, EndUser: "u", From: "other", To: "bl", Categories: []memory.Category{"preference"}, CreatedAt: at}),
		s.Usage.Record(ctx, &usage.Entry{ID: "usage-" + id, BusinessLine: "bl", EndUser: "u", Kind: usage.Model, Cost: 7, At: at}),
		s.Push.Register(ctx, &notify.Device{BusinessLine: "bl", EndUser: "u", DeviceID: "push-" + id, Platform: "ios", Token: "token"}, at),
		s.Tiers.Put(ctx, "bl", "u", "pro", at),
		s.Consents.Put(ctx, "bl", "u", consent.Health, at),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func checkEndUserData(t *testing.T, ctx context.Context, s app.Stores, at time.Time, retained bool, anonymousCost int64) {
	t.Helper()
	check := func(name string, got, want int, err error) {
		t.Helper()
		if err != nil || got != want {
			t.Fatalf("%s count = %d, want %d: %v", name, got, want, err)
		}
	}
	want, namedCost := 0, int64(0)
	if retained {
		want, namedCost = 1, 7
	}
	nodes, err := s.Dir.List(ctx, node.Scope{BusinessLine: "bl", EndUser: "u"})
	check("Node", len(nodes), want, err)
	memories, err := s.Memories.List(ctx, "u", []memory.Scope{{BusinessLine: "bl"}}, memory.Everything, 10)
	check("Memory", len(memories), want, err)
	accesses, err := s.Memories.Accesses(ctx, "u", "bl", at.Add(-time.Hour), 10)
	check("Memory access", len(accesses), want, err)
	grants, err := s.Grants.List(ctx, "u", "bl")
	check("Grant", len(grants), 2*want, err)
	devices, err := s.Push.List(ctx, "bl", "u")
	check("Push", len(devices), want, err)
	tier, err := s.Tiers.Get(ctx, "bl", "u")
	if err != nil || (tier == "pro") != retained || (!retained && tier != "") {
		t.Fatalf("tier = %q, retained %v: %v", tier, retained, err)
	}
	consentAt, err := s.Consents.Get(ctx, "bl", "u", consent.Health)
	if err != nil || consentAt.IsZero() == retained {
		t.Fatalf("consent = %v, retained %v: %v", consentAt, retained, err)
	}
	for user, want := range map[string]int64{"u": namedCost, usage.Anonymous: anonymousCost, "": namedCost + anonymousCost} {
		got, err := s.Usage.Spent(ctx, "bl", user, at.Add(-time.Hour), at.Add(2*time.Hour))
		if err != nil || got != want {
			t.Fatalf("Usage spent(%q) = %d, want %d: %v", user, got, want, err)
		}
	}
	rows, err := s.Usage.Report(ctx, usage.Query{BusinessLine: "bl", EndUser: "u", From: at.Add(-time.Hour), To: at.Add(2 * time.Hour), GroupBy: usage.ByEndUser})
	check("named Usage", len(rows), want, err)
}

func TestHTTPAndExpiredEndUserBarrierCleanSameData(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Date(2026, 10, 28, 0, 0, 0, 0, time.UTC))
	core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, EndUserGrace: time.Hour})
	// 事后替换存储和 Memory 服务，旧方法值无法清除以下写入。
	replacement := app.Memory(clk)
	core.Stores.Dir, core.Stores.Usage, core.Stores.Push = replacement.Dir, replacement.Usage, replacement.Push
	core.Stores.Memories, core.Stores.Grants = replacement.Memories, replacement.Grants
	core.Memory = &memory.Service{Store: replacement.Memories, Grants: replacement.Grants}
	cleanups := 0
	core.EndUserData = append(core.EndUserData, lifecycle.EndUserHolder{Name: "count", Delete: func(context.Context, string, string) error {
		cleanups++
		return nil
	}})
	at := clk.Now()
	writeEndUserData(t, ctx, core.Stores, at, "initial")
	checkEndUserData(t, ctx, core.Stores, at, true, 0)
	// 注销路由只需要 Service，清理项均由 Core 装配。
	handler := (&httpapi.Server{Service: core.Service}).Handler()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, "/v1/end_users/u?business_line=bl", nil))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("HTTP deletion = %d: %s", rec.Code, rec.Body.String())
	}
	checkEndUserData(t, ctx, core.Stores, at, false, 7)
	if cleanups != 1 {
		t.Fatalf("HTTP called added holder %d times, want 1", cleanups)
	}
	j := core.Janitor("j", nil, nil, 0)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	clk.Advance(30 * time.Minute)
	// 绕过写后复查，模拟在提交存储后、检查屏障前崩溃的写入方。
	writeEndUserData(t, ctx, core.Stores, clk.Now(), "late")
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	checkEndUserData(t, ctx, core.Stores, at, true, 7)
	clk.Advance(30 * time.Minute)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	checkEndUserData(t, ctx, core.Stores, at, false, 14)
	if cleanups != 2 {
		t.Fatalf("Janitor total calls to added holder = %d, want 2", cleanups)
	}
	if _, err := core.Stores.Deletions.GetEndUser(ctx, "bl", "u"); !errors.Is(err, lifecycle.ErrNotFound) {
		t.Fatalf("expired barrier = %v", err)
	}
}

func TestEndUserGraceStartsAfterAllCleanup(t *testing.T) {
	ctx := context.Background()
	c := clock.NewFake(time.Date(2026, 10, 27, 0, 0, 0, 0, time.UTC))
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "echo/any"})
	if err != nil {
		t.Fatal(err)
	}
	core := app.NewCore(app.Memory(c), app.Options{Clock: c, Agents: agents, EndUserGrace: time.Hour})
	svc, d := core.Service, core.Stores.Deletions
	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"})
	if err != nil {
		t.Fatal(err)
	}
	// 已单独删除的 Session 不属于这次 Request，仍须等它清理完成。
	if err := svc.Delete(ctx, sid, "end_user", ""); err != nil {
		t.Fatal(err)
	}
	fail := true
	core.EndUserData = append(core.EndUserData, lifecycle.EndUserHolder{Name: "failure", Delete: func(context.Context, string, string) error {
		if fail {
			return errors.New("removal failed")
		}
		return nil
	}})
	if _, err := svc.DeleteEndUser(ctx, "bl", "u"); err == nil {
		t.Fatal("failed remover accepted")
	}
	b, err := d.GetEndUser(ctx, "bl", "u")
	if err != nil {
		t.Fatal(err)
	}
	requestID := b.RequestID
	j := core.Janitor("j", nil, nil, 0)
	c.Advance(72 * time.Hour)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	b, err = d.GetEndUser(ctx, "bl", "u")
	if err != nil || b.Sealed || !b.CompletedAt.IsZero() {
		t.Fatalf("failed deletion = %+v, %v", b, err)
	}
	fail = false
	if retry, err := svc.DeleteEndUser(ctx, "bl", "u"); err != nil || retry != requestID {
		t.Fatalf("retry = %s, %v", retry, err)
	}
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	b, err = d.GetEndUser(ctx, "bl", "u")
	if err != nil || !b.CompletedAt.IsZero() {
		t.Fatalf("completed before session cleanup = %+v, %v", b, err)
	}
	for range 10 {
		did, err := j.Step(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !did {
			break
		}
	}
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	b, err = d.GetEndUser(ctx, "bl", "u")
	if err != nil || !b.CompletedAt.Equal(c.Now()) || !b.ExpiresAt.Equal(c.Now().Add(time.Hour)) {
		t.Fatalf("grace = %+v, %v", b, err)
	}
	c.Advance(time.Hour)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := d.GetEndUser(ctx, "bl", "u"); !errors.Is(err, lifecycle.ErrNotFound) {
		t.Fatalf("expired barrier = %v", err)
	}
	if _, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"}); err != nil {
		t.Fatalf("reuse after grace = %v", err)
	}
}

type failSessionMark struct {
	lifecycle.Deletions
	fail bool
}

func (d *failSessionMark) Mark(ctx context.Context, t *lifecycle.Tombstone) (bool, error) {
	if d.fail {
		d.fail = false
		return false, errors.New("session mark failed")
	}
	return d.Deletions.Mark(ctx, t)
}

func TestEndUserJanitorRepairsFailedSessionMark(t *testing.T) {
	ctx := context.Background()
	c := clock.NewFake(time.Unix(1000, 0))
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "echo/any"})
	if err != nil {
		t.Fatal(err)
	}
	stores := app.Memory(c)
	d := &failSessionMark{Deletions: stores.Deletions}
	stores.Deletions = d
	core := app.NewCore(stores, app.Options{Clock: c, Agents: agents})
	if _, err := core.Service.DeleteEndUser(ctx, "bl", "u"); err != nil {
		t.Fatal(err)
	}
	d.fail = true
	if _, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"}); err == nil {
		t.Fatal("creation accepted despite the barrier")
	}
	b, err := d.GetEndUser(ctx, "bl", "u")
	if err != nil || len(b.Sessions) != 1 {
		t.Fatalf("tracked session = %+v, %v", b, err)
	}
	if _, err := d.Get(ctx, b.Sessions[0]); !errors.Is(err, lifecycle.ErrNotFound) {
		t.Fatalf("failed mark unexpectedly persisted: %v", err)
	}
	j := core.Janitor("j", nil, nil, 0)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	b, err = d.GetEndUser(ctx, "bl", "u")
	if err != nil || b.CompletedAt.IsZero() {
		t.Fatalf("failed mark never recovered: %+v, %v", b, err)
	}
	if ids, err := stores.Index.IDsOf(ctx, "bl", "u"); err != nil || len(ids) != 0 {
		t.Fatalf("personal data after recovery = %v, %v", ids, err)
	}
}

type failingExpiryTiers struct {
	usage.TierStore
	fail bool
}

func (s *failingExpiryTiers) Delete(ctx context.Context, bl, eu string) error {
	if s.fail {
		return errors.New("tier cleanup unavailable")
	}
	return s.TierStore.Delete(ctx, bl, eu)
}

func TestExpiredEndUserBarrierClearsTierAfterWriterCrash(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Date(2026, 10, 28, 0, 0, 0, 0, time.UTC))
	stores := app.Memory(clk)
	raw := stores.Tiers
	tiers := &failingExpiryTiers{TierStore: raw}
	stores.Tiers = tiers
	// 已撤掉配额配置也必须清除历史分配。
	core := app.NewCore(stores, app.Options{Clock: clk, EndUserGrace: time.Hour})
	if _, err := core.Service.DeleteEndUser(ctx, "bl", "u"); err != nil {
		t.Fatal(err)
	}
	j := core.Janitor("j", nil, nil, 0)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	b, err := stores.Deletions.GetEndUser(ctx, "bl", "u")
	if err != nil || b.CompletedAt.IsZero() {
		t.Fatalf("completed barrier: %+v, %v", b, err)
	}
	// 首次清理完成后在途写入才落盘，写入进程崩溃，没有执行复查。
	if err := raw.Put(ctx, "bl", "u", "pro", clk.Now()); err != nil {
		t.Fatal(err)
	}
	if tier, err := core.Service.Tiers.Get(ctx, "bl", "u"); err != nil || tier != "pro" {
		t.Fatalf("late assignment: %q, %v", tier, err)
	}
	clk.Advance(time.Hour - time.Nanosecond)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if tier, err := raw.Get(ctx, "bl", "u"); err != nil || tier != "pro" {
		t.Fatalf("cleanup ran before grace ended: %q, %v", tier, err)
	}
	clk.Advance(time.Nanosecond)
	tiers.fail = true
	if err := j.Sweep(ctx); err == nil {
		t.Fatal("cleanup failure was ignored")
	}
	if saved, err := stores.Deletions.GetEndUser(ctx, "bl", "u"); err != nil || saved.RequestID != b.RequestID || !saved.ExpiresAt.Equal(b.ExpiresAt) {
		t.Fatalf("cleanup failure removed or changed barrier: %+v, %v", saved, err)
	}
	if tier, err := raw.Get(ctx, "bl", "u"); err != nil || tier != "pro" {
		t.Fatalf("failed cleanup unexpectedly changed assignment: %q, %v", tier, err)
	}
	// 在失效前再填缓存，成功重试必须使它立即失效。
	if _, err := core.Service.Tiers.Get(ctx, "bl", "u"); err != nil {
		t.Fatal(err)
	}
	tiers.fail = false
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := stores.Deletions.GetEndUser(ctx, "bl", "u"); !errors.Is(err, lifecycle.ErrNotFound) {
		t.Fatalf("retry retained barrier: %v", err)
	}
	for _, s := range []usage.TierStore{raw, core.Service.Tiers} {
		if tier, err := s.Get(ctx, "bl", "u"); err != nil || tier != "" {
			t.Fatalf("writer crash left tier after barrier removal: %q, %v", tier, err)
		}
	}
}
