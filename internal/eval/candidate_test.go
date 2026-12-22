package eval

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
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

// 委托必须走评测的默认版本，不能选到另一个用例为主 Agent 派生的临时版本。
func TestDelegationKeepsStableVersion(t *testing.T) {
	cfg, cases := candidateSuite(t)
	cfg.ModelOverride = "fake/changed"
	cases[0].Capabilities = []string{"agent:custom"}
	reg, versions, err := derive(cfg, cases)
	if err != nil {
		t.Fatal(err)
	}
	child, err := reg.Resolve("assistant", "eval-user")
	if err != nil || child.Version != "1" || child.Model != cfg.ModelOverride || len(child.Capabilities) != 0 {
		t.Fatalf("委托版本或能力不符: %+v, %v", child, err)
	}
	parent, err := reg.Get(&v1.AgentRef{Name: "assistant", Version: versions.derived("direct", "assistant")})
	if err != nil || parent.Instructions != "candidate" || parent.Model != cfg.ModelOverride || !slices.Equal(parent.Capabilities, cases[0].Capabilities) {
		t.Fatalf("主 Agent 派生错误: %+v, %v", parent, err)
	}
	stable, err := cfg.Agents.Default("assistant")
	if err != nil || stable.Model != "fake/any" || len(stable.Capabilities) != 0 {
		t.Fatalf("改写了原始 Agent: %+v, %v", stable, err)
	}
}

type delegateEcho struct{}

func (delegateEcho) Generate(ctx context.Context, req *model.Request, emit func(model.Delta)) (*model.Response, error) {
	if req.System == "candidate" {
		return script{}.Generate(ctx, req, emit)
	}
	return versionEcho{}.Generate(ctx, req, emit)
}

func TestIsolatedSpecialists(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"north", "south"} {
		writeCase(t, dir, name, `name: `+name+`
trials: 2
capabilities: ["agent:reviewer"]
setup:
  agents: [{name: reviewer, instructions: "`+name+`", description: 核验材料}]
turns:
  - input: 'call agent__reviewer {"task":"核验材料"}'
    expect:
      calls: ["agent__reviewer"]
      reply_contains: ["`+name+`"]
`)
	}
	cases, err := LoadSuite(dir)
	if err != nil {
		t.Fatal(err)
	}
	cfg, _ := candidateSuite(t)
	cfg.Parallel = 4
	gw := model.NewGateway()
	gw.Register("fake", delegateEcho{})
	cfg.Model = gw
	rep, err := Run(t.Context(), cfg, cases)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range rep.Cases {
		if c.Passed != 2 {
			t.Fatalf("同名专员相互影响: %+v", c)
		}
	}
	writeCase(t, dir, "dup", "name: dup\nsetup: {agents: [{name: a}, {name: a}]}\nturns: [{input: hi}]\n")
	if _, err := LoadSuite(dir); err == nil {
		t.Fatal("允许同一用例重复声明专员")
	}
}
