package app_test

import (
	"slices"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/extloop"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

func TestCoreLoopWiring(t *testing.T) {
	clk := clock.Real{}
	reg := extloop.NewRegistry([]extloop.Server{
		{Name: "plan", BusinessLine: "legacy"},
		{Name: "plan", BusinessLine: "default", Protocol: extloop.ProtocolV2},
		{Name: "plan", BusinessLine: "custom", Protocol: extloop.ProtocolV2, Timeout: time.Second, MaxBarrierRetries: 7, Debounce: time.Millisecond},
	}, nil)
	core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, Loops: reg})
	cfg := core.WorkerConfig("w", workqueue.Pool{}, nil)
	for _, bl := range []string{"legacy", "missing"} {
		if loop, ok, err := cfg.ExecutionLoops.ExecutionLoop(bl, "plan"); loop != nil || ok || err != nil {
			t.Fatalf("%s: %v %v %v", bl, loop, ok, err)
		}
	}
	if _, err := cfg.Loops.Loop("legacy", "plan"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		bl       string
		timeout  time.Duration
		retries  int
		debounce time.Duration
	}{
		{"default", extloop.DefaultTimeout, extloop.DefaultMaxBarrierRetries, 0},
		{"custom", time.Second, 7, time.Millisecond},
	} {
		loop, ok, err := cfg.ExecutionLoops.ExecutionLoop(tc.bl, "plan")
		if err != nil || !ok || loop.Timeout() != tc.timeout || loop.MaxBarrierRetries() != tc.retries || loop.Debounce() != tc.debounce {
			t.Fatalf("%s: %v %v %v", tc.bl, loop, ok, err)
		}
	}
}

func TestCoreDecisionModels(t *testing.T) {
	agents, err := agentdef.NewRegistry(
		&agentdef.Def{Name: "local", Version: "1", Model: "p/main", Context: agentdef.Context{SummaryModel: "p/summary"}},
		&agentdef.Def{Name: "remote", Version: "1", Loop: &agentdef.LoopRef{Server: "plan", Models: []string{"p/remote"}}, Context: agentdef.Context{Scope: agentdef.ScopeRun}},
	)
	if err != nil {
		t.Fatal(err)
	}
	clk := clock.Real{}
	core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, Agents: agents})
	for _, tc := range []struct {
		name, entry string
		models      []string
	}{
		{"local", "", []string{"p/main", "p/summary"}},
		{"remote", "bridge", []string{"p/remote"}},
	} {
		st := &session.State{Agent: &v1.AgentRef{Name: tc.name, Version: "1"}, Created: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u"}}
		for range 2 {
			opts, err := core.ExecutionOptions(t.Context(), st)
			if err != nil || opts.OptionalMeta["entry"] != tc.entry || !slices.Equal(opts.AllowedModels, tc.models) {
				t.Fatalf("%s: %v %v", tc.name, opts, err)
			}
			opts.AllowedModels[0] = "changed"
		}
	}
}
