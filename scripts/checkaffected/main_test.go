package main

import (
	"slices"
	"testing"
)

func fixturePkgs() []pkgInfo {
	const m = "yanshi/"
	return []pkgInfo{
		{ImportPath: m + "internal/model/openaicompat", Dir: "internal/model/openaicompat"},
		{ImportPath: m + "internal/commandconfig", Dir: "internal/commandconfig", Imports: []string{m + "internal/model/openaicompat"}},
		{ImportPath: m + "internal/agent/stdloop", Dir: "internal/agent/stdloop", TestImports: []string{m + "internal/model/openaicompat"}},
		{ImportPath: m + "internal/eval", Dir: "internal/eval", Imports: []string{m + "internal/commandconfig"}},
		{ImportPath: m + "cmd/yanshi-eval", Dir: "cmd/yanshi-eval", Imports: []string{m + "internal/commandconfig", m + "internal/eval"}},
		{ImportPath: m + "cmd/yanshi", Dir: "cmd/yanshi", Imports: []string{m + "internal/commandconfig"}},
		{ImportPath: m + "internal/pg", Dir: "internal/pg"},
		{ImportPath: m + "internal/pg/pgtest", Dir: "internal/pg/pgtest", Imports: []string{m + "internal/pg"}},
		{ImportPath: m + "internal/session", Dir: "internal/session"},
		{ImportPath: m + "internal/app", Dir: "internal/app", Imports: []string{m + "internal/pg", m + "internal/session"}},
		{ImportPath: m + "internal/e2e", Dir: "internal/e2e", TestImports: []string{m + "internal/app"}},
		{ImportPath: m + "internal/sim", Dir: "internal/sim", TestImports: []string{m + "internal/app"}},
		{ImportPath: m + "internal/webui", Dir: "internal/webui"},
		{ImportPath: m + "internal/usage", Dir: "internal/usage"},
		{ImportPath: m + "scripts/docrefs", Dir: "scripts/docrefs"},
		{ImportPath: m + "scripts/archlint", Dir: "scripts/archlint"},
	}
}

func TestBuildPlan(t *testing.T) {
	pkgs := fixturePkgs()

	t.Run("docs only", func(t *testing.T) {
		p := buildPlan([]string{"docs/guides/evaluation.md", "AGENTS.md"}, pkgs, "yanshi")
		if !p.docsOnly || p.fullCheck || len(p.racePkgs) != 0 || p.needPG || p.needS3 || p.needDocker || p.needSim || p.needWeb {
			t.Fatalf("unexpected docs-only plan: %+v", p)
		}
	})

	t.Run("peripheral go and config", func(t *testing.T) {
		p := buildPlan([]string{
			"internal/model/openaicompat/openaicompat.go",
			"cmd/yanshi-eval/evalcmd.go",
			"pricing.yaml",
			"Makefile",
		}, pkgs, "yanshi")
		if p.docsOnly || p.fullCheck || p.needPG || p.needS3 || p.needDocker || p.needSim || p.needWeb || p.e2eFull {
			t.Fatalf("unexpected peripheral flags: %+v", p)
		}
		for _, want := range []string{
			"./internal/model/openaicompat",
			"./internal/commandconfig",
			"./internal/agent/stdloop",
			"./cmd/yanshi",
			"./cmd/yanshi-eval",
			"./internal/usage",
			"./scripts/docrefs",
			"./scripts/archlint",
		} {
			if !slices.Contains(p.racePkgs, want) {
				t.Fatalf("missing %s in racePkgs %v", want, p.racePkgs)
			}
		}
	})

	t.Run("test-only edit does not fan out", func(t *testing.T) {
		p := buildPlan([]string{"internal/pg/migrate_test.go"}, pkgs, "yanshi")
		if !slices.Equal(p.racePkgs, []string{"./internal/pg"}) {
			t.Fatalf("racePkgs = %v, want [./internal/pg]", p.racePkgs)
		}
		if !p.needPG || p.needSim || p.e2eFull || p.needS3 || p.needDocker {
			t.Fatalf("unexpected test-only flags: %+v", p)
		}
		if !buildPlan([]string{"cmd/yanshi/shards_test.go"}, pkgs, "yanshi").needPG {
			t.Fatal("cmd/yanshi/shards_test.go should require PG")
		}
		if buildPlan([]string{"cmd/yanshi/providers_test.go"}, pkgs, "yanshi").needPG {
			t.Fatal("cmd/yanshi/providers_test.go should not require PG")
		}
	})

	t.Run("web sdk edit", func(t *testing.T) {
		p := buildPlan([]string{"sdk/web/src/client.ts"}, pkgs, "yanshi")
		if !p.needWeb || !p.needNode || !p.e2eWebOnly || p.e2eFull || p.needPG || p.needS3 || p.needDocker || p.needSim {
			t.Fatalf("unexpected web plan: %+v", p)
		}
	})

	t.Run("kernel edit propagates to app e2e and sim", func(t *testing.T) {
		p := buildPlan([]string{"internal/session/reduce.go"}, pkgs, "yanshi")
		if !p.needPG || !p.needS3 || !p.needDocker || !p.needSim || !p.e2eFull || !p.needWeb || !p.needNode {
			t.Fatalf("unexpected kernel plan: %+v", p)
		}
		if slices.Contains(p.racePkgs, "./internal/sim") {
			t.Fatalf("racePkgs must exclude ./internal/sim: %v", p.racePkgs)
		}
		if !slices.Contains(p.racePkgs, "./internal/app") || !slices.Contains(p.racePkgs, "./internal/e2e") {
			t.Fatalf("missing app/e2e in racePkgs: %v", p.racePkgs)
		}
	})

	t.Run("global file triggers full check", func(t *testing.T) {
		for _, f := range []string{"go.mod", "unknown_root_file.xyz"} {
			p := buildPlan([]string{f}, pkgs, "yanshi")
			if !p.fullCheck || !p.needSim || p.simPGOnly || !p.needPG || !p.needWeb || !p.needBufLint {
				t.Fatalf("%s should trigger full check, got %+v", f, p)
			}
			if slices.Contains(p.racePkgs, "./internal/sim") {
				t.Fatalf("%s: racePkgs must exclude ./internal/sim", f)
			}
		}
	})

	t.Run("pg-only production edits prune pure-memory sim", func(t *testing.T) {
		p := buildPlan([]string{"internal/pg/pg.go"}, pkgs, "yanshi")
		if !p.needSim || !p.simPGOnly || !p.needPG {
			t.Fatalf("internal/pg/pg.go should set simPGOnly=true, got %+v", p)
		}
		for _, files := range [][]string{
			{"internal/app/app.go"},
			{"internal/session/reduce.go"},
			{"internal/pg/pg.go", "internal/session/reduce.go"},
			{"internal/pg/pg.go", "internal/sim/pg_test.go"},
		} {
			p := buildPlan(files, pkgs, "yanshi")
			if !p.needSim || p.simPGOnly {
				t.Fatalf("%v should run full sim (simPGOnly=false), got %+v", files, p)
			}
		}
	})
}
