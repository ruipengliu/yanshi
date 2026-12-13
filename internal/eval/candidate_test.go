package eval

import (
	"context"
	"maps"
	"strings"
	"testing"
	"time"

	"yanshi/internal/agent/agentdef"
	"yanshi/internal/model"
)

type versionEcho struct{}

func (versionEcho) Generate(_ context.Context, req *model.Request, _ func(model.Delta)) (*model.Response, error) {
	return &model.Response{Content: model.TextBlocks(req.System)}, nil
}

func candidateSuite(t *testing.T) (Config, []*Case) {
	t.Helper()
	reg, err := agentdef.NewRegistry(
		&agentdef.Def{Name: "assistant", Version: "1", Instructions: "stable", Model: "fake/any"},
		&agentdef.Def{Name: "assistant", Version: "2", Instructions: "candidate", Model: "fake/any"},
		&agentdef.Def{Name: "other", Version: "3", Instructions: "other-agent", Model: "fake/any"})
	if err != nil {
		t.Fatal(err)
	}
	reg.SetReleases(agentdef.Releases{"assistant": {Stable: "1"}})
	gw := model.NewGateway()
	gw.Register("fake", versionEcho{})
	cfg := Config{Agents: reg, Model: gw, AgentCandidates: map[string]string{"assistant": "2"}, TurnTimeout: 5 * time.Second}
	turn := func(name, expected string) Turn {
		return Turn{Input: "hi", NewSession: name != "", Agent: name, Expect: Expect{Status: "completed", ReplyContains: []string{expected}}}
	}
	return cfg, []*Case{
		{Name: "direct", Agent: "assistant", Trials: 1, Turns: []Turn{turn("", "candidate")}},
		{Name: "switch", Agent: "other", Trials: 1, Turns: []Turn{turn("", "other-agent"), turn("assistant", "candidate")}},
	}
}

func TestNamedCandidateUsesSelectedVersions(t *testing.T) {
	cfg, cases := candidateSuite(t)
	rep, err := Run(t.Context(), cfg, cases)
	if err != nil {
		t.Fatal(err)
	}
	want := []map[string]string{{"assistant": "2"}, {"other": "3", "assistant": "2"}}
	for i, c := range rep.Cases {
		if c.Passed != 1 || !maps.Equal(c.AgentVersions, want[i]) {
			t.Fatalf("实际回复与版本不符: %+v", c)
		}
	}
	if md := rep.Markdown(nil, nil); !strings.Contains(md, "assistant@2") || !strings.Contains(md, "other@3") || strings.Contains(md, "+eval-") {
		t.Fatalf("报告未标明原始版本: %s", md)
	}
	stable, err := cfg.Agents.Default("assistant")
	if err != nil || stable.Version != "1" {
		t.Fatalf("评测改变了稳定版本: %v, %v", stable, err)
	}
}

func TestNamedCandidateRejectsInvalidSelections(t *testing.T) {
	for _, tc := range []struct{ name, agent, version, global string }{
		{"absent", "assistant", "no-such", ""}, {"unused", "unknown", "1", ""}, {"empty", "assistant", "", ""}, {"mixed", "assistant", "2", "2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, cases := candidateSuite(t)
			cfg.AgentVersion = tc.global
			cfg.AgentCandidates = map[string]string{tc.agent: tc.version}
			if _, err := Run(t.Context(), cfg, cases[:1]); err == nil {
				t.Fatal("无效的候选版本配置被忽略")
			}
		})
	}
}

func TestNamedCandidateRejectsSkippedSelection(t *testing.T) {
	cfg, cases := candidateSuite(t)
	cases[0].Requires = []string{"sandbox"}
	cases[1].Turns = cases[1].Turns[:1]
	if _, err := Run(t.Context(), cfg, cases); err == nil || !strings.Contains(err.Error(), "assistant") {
		t.Fatalf("跳过全部候选用例仍报告成功: %v", err)
	}
}

func TestSwitchToMissingLoopSkipsWholeCase(t *testing.T) {
	cfg, cases := candidateSuite(t)
	agents, err := agentdef.NewRegistry(
		&agentdef.Def{Name: "other", Version: "1", Model: "fake/any"},
		&agentdef.Def{Name: "assistant", Version: "2", Loop: &agentdef.LoopRef{Server: "unavailable"}, Context: agentdef.Context{Scope: agentdef.ScopeRun}})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Agents = agents
	cfg.AgentCandidates = nil
	rep, err := Run(t.Context(), cfg, cases[1:])
	if err != nil || len(rep.Cases) != 1 || !strings.Contains(rep.Cases[0].Skipped, "unavailable") {
		t.Fatalf("切换轮次的外部循环缺失应跳过: %+v, %v", rep, err)
	}
}
