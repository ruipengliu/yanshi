package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"yanshi/internal/commandconfig"
	"yanshi/internal/eval"
)

func writeReport(t *testing.T, path string, r *eval.Report) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := r.WriteJSON(path); err != nil {
		t.Fatal(err)
	}
}

// TestEvalAB 走一遍 make eval-ab 最后的归类：对照提交的报告（旧版本，没有来源）与当前报告各自找到同一基线。
func TestEvalAB(t *testing.T) {
	dir := t.TempDir()
	pass := eval.CaseResult{Trials: 3, Passed: 3, PassRate: 1}
	fail := eval.CaseResult{Trials: 3, Passed: 0, PassRate: 0}
	named := func(c eval.CaseResult, name string) eval.CaseResult { c.Name = name; return c }
	baseline := filepath.Join(dir, "baselines", "default.json")
	writeReport(t, baseline, &eval.Report{Cases: []eval.CaseResult{named(pass, "drift"), named(pass, "code")},
		Provenance: []eval.Provenance{{Commit: "80722a9d57462c3880a1f2b5a1b7a8736a0dd3f7"}}})
	writeReport(t, filepath.Join(dir, "base", "20261129-100000", "report.json"),
		&eval.Report{Cases: []eval.CaseResult{named(fail, "drift"), named(pass, "code")}})
	current := filepath.Join(dir, "current", "20261129-120000", "report.json")
	writeReport(t, current, &eval.Report{Baseline: baseline, Cases: []eval.CaseResult{named(fail, "drift"), named(fail, "code")}})

	err := evalABCmd([]string{"-base", filepath.Join(dir, "base"), "-current", filepath.Join(dir, "current"), "-base-commit", "80722a9"})
	if err == nil || !strings.Contains(err.Error(), "1 regressed case") {
		t.Fatalf("want one unexplained case: %v", err)
	}
	// 只剩模型一侧的回归时成功退出。
	writeReport(t, current, &eval.Report{Baseline: baseline, Cases: []eval.CaseResult{named(fail, "drift"), named(pass, "code")}})
	if err := evalABCmd([]string{"-base", filepath.Join(dir, "base"), "-current", filepath.Join(dir, "current")}); err != nil {
		t.Fatal(err)
	}
	if err := evalABCmd([]string{"-base", filepath.Join(dir, "missing"), "-current", filepath.Join(dir, "current")}); err == nil {
		t.Fatal("missing base reports accepted")
	}
	if err := evalABCmd([]string{"-print-base", baseline, filepath.Join(dir, "absent.json")}); err != nil {
		t.Fatal(err)
	}
	legacy := filepath.Join(dir, "legacy.json")
	writeReport(t, legacy, &eval.Report{Cases: []eval.CaseResult{named(pass, "drift")}})
	if err := evalABCmd([]string{"-print-base", legacy}); err == nil || !strings.Contains(err.Error(), "BASE=") {
		t.Fatalf("legacy baseline: %v", err)
	}
}

func TestStampProvenance(t *testing.T) {
	t.Setenv("ARK_API_KEY", "secret")
	t.Setenv("ARK_BASE_URL", "https://user:pw@ark.example/api/v3?token=x")
	t.Setenv("TOKENHUB_API_KEY", "")
	t.Setenv("YANSHI_LOCAL_BASE_URL", "http://local.example/v1")
	// 在 git 工作区中取 HEAD；经 dev 同步的源码不含 .git，取 dev 传入的提交。
	t.Setenv("YANSHI_SOURCE_COMMIT", "feedface")
	rep := &eval.Report{Provenance: []eval.Provenance{{Models: []eval.ModelUse{{Ref: "ark/doubao", Calls: 1}, {Ref: "codex/gpt", Judge: true}}}}}
	stampProvenance(rep, commandconfig.Providers{}, readSourceRevision())
	p := rep.Provenance[0]
	// 只记用到的提供商，且不带凭据；记下了提交。
	if len(p.Endpoints) != 1 || p.Endpoints["ark"] != "https://ark.example/api/v3" || p.Commit == "" {
		t.Fatalf("provenance: %+v", p)
	}
}

func TestStampKeepsStartingRevision(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("YANSHI_SOURCE_COMMIT", "new")
	t.Setenv("YANSHI_SOURCE_DIRTY", "")
	for _, tc := range []struct {
		from                string
		wasDirty, wantDirty bool
	}{{"old", false, true}, {"new", false, false}, {"new", true, true}} {
		rep := &eval.Report{Provenance: []eval.Provenance{{}}}
		stampProvenance(rep, commandconfig.Providers{}, sourceRevision{commit: tc.from, dirty: tc.wasDirty})
		if p := rep.Provenance[0]; p.Commit != tc.from || p.Dirty != tc.wantDirty {
			t.Fatalf("开始来源 %v，报告 %+v", tc, p)
		}
	}
}
