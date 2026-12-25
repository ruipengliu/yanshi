package main

import (
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
)

func TestConfigureModelLimits(t *testing.T) {
	for _, tc := range []struct {
		name     string
		max, min int
		set      bool
		want     int
		invalid  bool
	}{
		{name: "unlimited"},
		{name: "ceil", max: 9, want: 2},
		{name: "exact", max: 16, want: 2},
		{name: "small", max: 2, want: 1},
		{name: "one needs explicit zero", max: 1, want: 1, invalid: true},
		{name: "one disabled", max: 1, set: true},
		{name: "disabled", max: 16, set: true},
		{name: "explicit", max: 16, min: 3, set: true, want: 3},
		{name: "negative", max: 8, min: -1, set: true, want: -1, invalid: true},
		{name: "equal", max: 8, min: 8, set: true, want: 8, invalid: true},
		{name: "greater", max: 8, min: 9, set: true, want: 9, invalid: true},
		{name: "ignored when unlimited", min: 3, set: true, want: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := cli.DefaultModelLimits
			l.MaxConcurrency, l.MinBackground = tc.max, tc.min
			got, err := cli.ConfigureModelLimits(l, tc.set)
			if (err != nil) != tc.invalid || got.MinBackground != tc.want {
				t.Fatalf("limits %+v, err %v", got, err)
			}
			l.MinBackground = tc.want
			if got != l {
				t.Fatalf("other limits changed: got %+v, want %+v", got, l)
			}
		})
	}
}

func TestConfigureProviderModelLimits(t *testing.T) {
	global := cli.DefaultModelLimits
	global.MaxConcurrency, global.MinBackground, global.RPS = 16, 2, 10
	fs := flag.NewFlagSet("model-limits", flag.ContinueOnError)
	var specs multiFlag
	fs.Var(&specs, "model-limit", "")
	if err := fs.Parse([]string{
		"-model-limit", "openai:concurrency=1,rps=3.5",
		"-model-limit=anthropic:rps=0",
		"-model-limit", "openai:concurrency=17",
		"-model-limit", "local:concurrency=1,min-background=0",
	}); err != nil {
		t.Fatal(err)
	}
	got, err := (cli.Providers{}).ModelLimits(global, false, specs)
	if err != nil {
		t.Fatal(err)
	}
	openai, anthropic, local := global, global, global
	openai.MaxConcurrency, openai.MinBackground, openai.RPS = 17, 3, 3.5
	anthropic.RPS = 0
	local.MaxConcurrency, local.MinBackground = 1, 0
	if len(got) != 3 || got["openai"] != openai || got["anthropic"] != anthropic || got["local"] != local {
		t.Fatalf("provider limits %+v, want openai=%+v anthropic=%+v local=%+v", got, openai, anthropic, local)
	}

	got, err = (cli.Providers{}).ModelLimits(global, true, []string{"openai:concurrency=17", "local:concurrency=1", "local:min-background=0"})
	openai.MinBackground, openai.RPS = 2, 10
	if err != nil || got["openai"] != openai || got["local"] != local {
		t.Fatalf("explicit global minimum: limits %+v, err %v, want openai=%+v local=%+v", got, err, openai, local)
	}
}

func TestServeRejectsInvalidProviderModelLimitsBeforeLoadingAgents(t *testing.T) {
	for _, tc := range []struct {
		spec string
		want string
	}{
		{"other:rps=1", "unknown guarded provider"},
		{"openai:retry=1", "unknown key"},
		{"openai:rps=", "want key=value"},
		{"openai:concurrency=1.5", "concurrency must be"},
		{"openai:rps=NaN", "rps must be"},
		{"openai:concurrency=1", "model min background"},
		{"openai:concurrency=2,min-background=2", "model min background"},
	} {
		t.Run(tc.spec, func(t *testing.T) {
			args := []string{"-model-limit=" + tc.spec, "-targets=" + invalidModelTargetsDir(t)}
			if err := serve(args); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("serve(%v): %v, want %q", args, err, tc.want)
			}
		})
	}
}

func TestServeRejectsInvalidModelMinimumBeforeLoadingTargets(t *testing.T) {
	for _, args := range [][]string{
		{"-model-concurrency=1"},
		{"-model-concurrency=8", "-model-min-background=8"},
		{"-model-min-background=-1"},
	} {
		args = append(args, "-targets="+invalidModelTargetsDir(t))
		if err := serve(args); err == nil || !strings.HasPrefix(err.Error(), "model min background") {
			t.Fatalf("serve(%v): %v", args, err)
		}
	}
}

func TestServeAcceptsExplicitZeroModelMinimum(t *testing.T) {
	err := serve([]string{"-model-concurrency=1", "-model-min-background=0", "-targets=" + invalidModelTargetsDir(t)})
	if err == nil || !strings.HasPrefix(err.Error(), "load targets") {
		t.Fatalf("expected model validation to pass before loading targets: %v", err)
	}
}

func invalidModelTargetsDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "target.yaml"), []byte("["), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}
