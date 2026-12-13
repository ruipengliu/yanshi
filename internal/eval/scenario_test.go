package eval

import (
	"context"
	"strings"
	"testing"
	"time"

	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/memory"
	"yanshi/internal/model"
)

func scenarioConfig(t *testing.T) Config {
	t.Helper()
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "day", Version: "1", Model: "script/any", Capabilities: []string{"memory_save", "clock_now"}})
	if err != nil {
		t.Fatal(err)
	}
	gw := model.NewGateway()
	gw.Register("script", script{})
	cfg := Config{Agents: agents, Model: gw, Parallel: 2, TurnTimeout: 10 * time.Second}
	cfg.defaults()
	return cfg
}

func TestScenarioTimeLoad(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		{"invalid now", "now: yesterday\nturns: [{input: hi}]", "now must be RFC3339"},
		{"oneshot", "oneshot: test\nnow: '2026-10-23T18:30:00+08:00'\nturns: [{input: hi}]", "cannot configure Session"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeCase(t, dir, "invalid", "name: invalid\n"+tc.body+"\n")
			if _, err := LoadSuite(dir); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("load error = %v; want %q", err, tc.want)
			}
		})
	}
	dir := t.TempDir()
	writeCase(t, dir, "valid", "name: valid\nnow: '2026-10-23T18:30:00+08:00'\nturns: [{input: hi}]\n")
	cases, err := LoadSuite(dir)
	if err != nil || cases[0].Now == "" {
		t.Fatalf("scenario load = %+v, %v", cases, err)
	}
}

func TestScenarioMemoryExpiry(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := &Case{Name: "expiry", Agent: "day", Now: "2026-10-23T18:30:00+08:00"}
	in, err := start(ctx, scenarioConfig(t), []*Case{c})
	if err != nil {
		t.Fatal(err)
	}
	defer in.close()
	if in.svc.Store.Clock != in.clock || in.mems.Clock != in.clock {
		t.Fatal("kernel and Memory do not share the scenario clock")
	}
	req := memory.SaveRequest{BusinessLine: BusinessLine, EndUser: "expiry", CallID: "birthday", Category: memory.Plan, Content: "下个月八号过生日", ValidUntil: "2026-11-08"}
	if _, err := in.mems.Save(ctx, req); err != nil {
		t.Fatalf("scenario future plan rejected: %v", err)
	}
	in.clock.AdvanceTo(time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC))
	req.CallID = "expired-plan"
	if _, err := in.mems.Save(ctx, req); err == nil || !strings.Contains(err.Error(), "already passed") {
		t.Fatalf("expired scenario plan: %v", err)
	}
	mems, err := in.mems.Store.List(ctx, "expiry", []memory.Scope{{BusinessLine: BusinessLine}}, in.clock.Now(), memory.DefaultMaxPerUser)
	if err != nil || len(mems) != 0 {
		t.Fatalf("scenario expired memories = %v, %v", mems, err)
	}
}

func TestLegacyScenarioClockDefaults(t *testing.T) {
	dir := t.TempDir()
	writeCase(t, dir, "legacy", "name: legacy\nturns: [{input: hi}]\n")
	cases, err := LoadSuite(dir)
	if err != nil {
		t.Fatal(err)
	}
	c := cases[0]
	if isolatedClock(c) {
		t.Fatalf("legacy case changed: %+v", c)
	}
	before := time.Now()
	clk, err := scenarioClock(cases)
	if err != nil || clk.Now().Before(before) || clk.Now().After(time.Now()) {
		t.Fatalf("legacy clock changed: %v", err)
	}
}
