package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

const testMod = "github.com/ruipengliu/yanshi"

func fixturePkgs() []pkgInfo {
	const m = testMod + "/"
	return []pkgInfo{
		{ImportPath: m + "api/yanshi/v1", Dir: "api/yanshi/v1"},
		{ImportPath: m + "sdk/go/kernel", Dir: "sdk/go/kernel", Imports: []string{m + "api/yanshi/v1"}},
		{ImportPath: m + "internal/extensions/httpadapter", Dir: "internal/extensions/httpadapter"},
		{ImportPath: m + "internal/extensions/cli", Dir: "internal/extensions/cli", Imports: []string{m + "internal/extensions/httpadapter"}},
		{ImportPath: m + "cmd/yanshi", Dir: "cmd/yanshi", Imports: []string{m + "internal/extensions/cli"}},
		{ImportPath: m + "internal/platform/pg", Dir: "internal/platform/pg"},
		{ImportPath: m + "internal/platform/pg/pgtest", Dir: "internal/platform/pg/pgtest", Imports: []string{m + "internal/platform/pg"}},
		{ImportPath: m + "internal/kernel/session", Dir: "internal/kernel/session", Imports: []string{m + "api/yanshi/v1"}},
		{ImportPath: m + "internal/kernel/wiring", Dir: "internal/kernel/wiring", Imports: []string{m + "internal/platform/pg", m + "internal/kernel/session"}},
		{ImportPath: m + "internal/testkit/e2e", Dir: "internal/testkit/e2e", TestImports: []string{m + "internal/kernel/wiring"}},
		{ImportPath: m + "internal/testkit/sim", Dir: "internal/testkit/sim", TestImports: []string{m + "internal/kernel/wiring"}},
		{ImportPath: m + "scripts/docrefs", Dir: "scripts/docrefs"},
		{ImportPath: m + "scripts/archlint", Dir: "scripts/archlint"},
	}
}

func TestBuildPlan(t *testing.T) {
	pkgs := fixturePkgs()

	t.Run("docs only", func(t *testing.T) {
		p := buildPlan([]string{"docs/vision.md", "AGENTS.md"}, pkgs, testMod)
		if !p.docsOnly || p.fullCheck || len(p.racePkgs) != 0 || p.needPG || p.needSim || p.needWeb {
			t.Fatalf("unexpected docs-only plan: %+v", p)
		}
	})

	t.Run("peripheral go and config", func(t *testing.T) {
		p := buildPlan([]string{
			"internal/extensions/httpadapter/client.go",
			"Makefile",
		}, pkgs, testMod)
		if p.docsOnly || p.fullCheck || p.needPG || p.needSim || p.needWeb || p.e2eFull {
			t.Fatalf("unexpected peripheral flags: %+v", p)
		}
		for _, want := range []string{
			"./internal/extensions/httpadapter",
			"./internal/extensions/cli",
			"./cmd/yanshi",
			"./scripts/docrefs",
			"./scripts/archlint",
		} {
			if !slices.Contains(p.racePkgs, want) {
				t.Fatalf("missing %s in racePkgs %v", want, p.racePkgs)
			}
		}
	})

	t.Run("test-only edit does not fan out", func(t *testing.T) {
		p := buildPlan([]string{"internal/platform/pg/migrate_test.go"}, pkgs, testMod)
		if !slices.Equal(p.racePkgs, []string{"./internal/platform/pg"}) {
			t.Fatalf("racePkgs = %v, want [./internal/platform/pg]", p.racePkgs)
		}
		if !p.needPG || p.needSim || p.e2eFull {
			t.Fatalf("unexpected test-only flags: %+v", p)
		}
		if buildPlan([]string{"cmd/yanshi/providers_test.go"}, pkgs, testMod).needPG {
			t.Fatal("cmd/yanshi/providers_test.go should not require PG")
		}
	})

	t.Run("web sdk edit", func(t *testing.T) {
		p := buildPlan([]string{"sdk/web/src/client.ts"}, pkgs, testMod)
		if !p.needWeb || !p.needNode || !p.e2eWebOnly || p.e2eFull || p.needPG || p.needSim {
			t.Fatalf("unexpected web plan: %+v", p)
		}
	})

	t.Run("python sdk edit", func(t *testing.T) {
		p := buildPlan([]string{"sdk/python/src/yanshi/adapter.py"}, pkgs, testMod)
		if !p.needPython || !p.needLintGo || !p.e2ePythonOnly || p.needPG || p.needSim || p.needWeb {
			t.Fatalf("unexpected python plan: %+v", p)
		}
	})

	t.Run("api and proto edits trigger workspace reverse deps and module check", func(t *testing.T) {
		for _, f := range []string{"api/yanshi/v1/strict_decode.go", "proto/yanshi/v1/control.proto"} {
			p := buildPlan([]string{f}, pkgs, testMod)
			if !p.needCheckModules || !p.needBufLint || !p.needSim || !p.e2eFull {
				t.Fatalf("%s unexpected plan: %+v", f, p)
			}
			for _, want := range []string{"./api/yanshi/v1", "./sdk/go/kernel", "./internal/kernel/session", "./internal/testkit/e2e"} {
				if !slices.Contains(p.racePkgs, want) {
					t.Fatalf("%s missing %s in racePkgs %v", f, want, p.racePkgs)
				}
			}
		}
	})

	t.Run("tla spec edit triggers specs check", func(t *testing.T) {
		p := buildPlan([]string{"docs/specs/EffectLifecycle.tla"}, pkgs, testMod)
		if !p.needSpecs || p.fullCheck || p.docsOnly {
			t.Fatalf("unexpected spec plan: %+v", p)
		}
	})

	t.Run("kernel edit propagates to wiring e2e and sim", func(t *testing.T) {
		p := buildPlan([]string{"internal/kernel/session/reduce.go"}, pkgs, testMod)
		if !p.needPG || !p.needSim || !p.e2eFull || !p.needWeb || !p.needNode {
			t.Fatalf("unexpected kernel plan: %+v", p)
		}
		if slices.Contains(p.racePkgs, "./internal/testkit/sim") {
			t.Fatalf("racePkgs must exclude ./internal/testkit/sim: %v", p.racePkgs)
		}
		if !slices.Contains(p.racePkgs, "./internal/kernel/wiring") || !slices.Contains(p.racePkgs, "./internal/testkit/e2e") {
			t.Fatalf("missing wiring/e2e in racePkgs: %v", p.racePkgs)
		}
	})

	t.Run("global file triggers full check", func(t *testing.T) {
		for _, f := range []string{"go.mod", "unknown_root_file.xyz"} {
			p := buildPlan([]string{f}, pkgs, testMod)
			if !p.fullCheck || !p.needSim || p.simPGOnly || !p.needPG || !p.needWeb || !p.needBufLint {
				t.Fatalf("%s should trigger full check, got %+v", f, p)
			}
			if slices.Contains(p.racePkgs, "./internal/testkit/sim") {
				t.Fatalf("%s: racePkgs must exclude ./internal/testkit/sim", f)
			}
		}
	})

	t.Run("pg-only production edits prune pure-memory sim", func(t *testing.T) {
		p := buildPlan([]string{"internal/platform/pg/pg.go"}, pkgs, testMod)
		if !p.needSim || !p.simPGOnly || !p.needPG {
			t.Fatalf("internal/platform/pg/pg.go should set simPGOnly=true, got %+v", p)
		}
		for _, files := range [][]string{
			{"internal/kernel/wiring/kernel.go"},
			{"internal/kernel/session/reduce.go"},
			{"internal/platform/pg/pg.go", "internal/kernel/session/reduce.go"},
			{"internal/platform/pg/pg.go", "internal/testkit/sim/pg_test.go"},
		} {
			p := buildPlan(files, pkgs, testMod)
			if !p.needSim || p.simPGOnly {
				t.Fatalf("%v should run full sim (simPGOnly=false), got %+v", files, p)
			}
		}
	})
}

func TestSimDetRegexMatchesDeterministicSuite(t *testing.T) {
	detRe := regexp.MustCompile(simDetRegex)
	pgRe := regexp.MustCompile(simPGRegex)

	files, err := filepath.Glob(filepath.Join("..", "..", "internal", "testkit", "sim", "*_test.go"))
	if err != nil {
		t.Fatalf("glob sim tests: %v", err)
	}
	if len(files) == 0 {
		t.Fatal("no *_test.go files found in internal/testkit/sim")
	}
	fset := token.NewFileSet()
	var detMatched, pgMatched []string
	for _, path := range files {
		f, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || !strings.HasPrefix(fn.Name.Name, "Test") {
				continue
			}
			name := fn.Name.Name
			if detRe.MatchString(name) {
				detMatched = append(detMatched, name)
			}
			if pgRe.MatchString(name) {
				pgMatched = append(pgMatched, name)
			}
		}
	}
	if len(detMatched) == 0 {
		t.Fatalf("simDetRegex %q matched 0 tests in internal/testkit/sim", simDetRegex)
	}
	if len(pgMatched) == 0 {
		t.Fatalf("simPGRegex %q matched 0 tests in internal/testkit/sim", simPGRegex)
	}
	for _, want := range []string{
		"TestSimulationIsDeterministic",
		"TestEffectsSimulationIsDeterministic",
		"TestScheduleSimulationIsDeterministic",
		"TestArchiveSimulationIsDeterministic",
		"TestGatewaySimulationIsDeterministic",
	} {
		if !slices.Contains(detMatched, want) {
			t.Fatalf("simDetRegex %q did not match %s (matched=%v)", simDetRegex, want, detMatched)
		}
	}
	if detRe.MatchString("TestPostgresMatchesMemory") {
		t.Fatalf("simDetRegex %q must not match PG-only simulation test", simDetRegex)
	}
}
