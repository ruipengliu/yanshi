package eval

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"yanshi/internal/agentdef"
	"yanshi/internal/model"
	"yanshi/internal/xinli"
)

type unavailableForUnrelatedUser struct{ xinli.Store }

func (s unavailableForUnrelatedUser) Read(ctx context.Context, o xinli.Owner) (xinli.Data, error) {
	if strings.HasPrefix(o.EndUser, "eval-plain-") {
		return xinli.Data{}, errors.New("unrelated business database is unavailable")
	}
	return s.Store.Read(ctx, o)
}

func TestUnrelatedEvalDoesNotDependOnXinliDatabase(t *testing.T) {
	dir := t.TempDir()
	writeCase(t, dir, "xinli", `name: xinli
setup: {xinli: {}}
turns:
  - input: start
    expect: {status: completed}
`)
	writeCase(t, dir, "plain", `name: plain
turns:
  - input: first
    expect: {status: completed}
  - input: second
    expect: {status: completed}
`)
	cases, err := LoadSuite(dir)
	if err != nil {
		t.Fatal(err)
	}
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "assistant", Version: "1", Model: "script/any"})
	if err != nil {
		t.Fatal(err)
	}
	gw := model.NewGateway()
	gw.Register("script", script{})
	report, err := Run(t.Context(), Config{Agents: agents, Model: gw, XinliStore: unavailableForUnrelatedUser{xinli.NewMemStore()}, TurnTimeout: 3 * time.Second, Trials: 1}, cases)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range report.Cases {
		if c.Passed != 1 {
			t.Fatalf("unrelated case read business state: %+v", c)
		}
	}
}
