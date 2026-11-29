package eval

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"yanshi/internal/model"
)

var (
	day1 = time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)
	day2 = time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
)

func lite(served string) []ModelUse {
	return []ModelUse{{Ref: "ark/doubao-seed-2-1-lite", Served: []string{served}, Calls: 10}, {Ref: "codex/gpt-6.1-sol:high", Calls: 3, Judge: true}}
}

func TestProvenanceRoundTripAndLegacy(t *testing.T) {
	dir := t.TempDir()
	rep := &Report{StartedAt: day1, Baseline: "evals/baselines/default.json", Cases: []CaseResult{{Name: "a", Trials: 1}},
		Provenance: []Provenance{{Date: day1, Commit: "80722a9d57462c3880a1f2b5a1b7a8736a0dd3f7", Dirty: true,
			Models: lite("doubao-seed-2-1-lite-251015"), Endpoints: map[string]string{"ark": "https://ark.example/api/v3"}}}}
	p := filepath.Join(dir, "report.json")
	if err := rep.WriteJSON(p); err != nil {
		t.Fatal(err)
	}
	got, err := LoadReport(p)
	if err != nil || !reflect.DeepEqual(got.Provenance, rep.Provenance) || got.Baseline != rep.Baseline {
		t.Fatalf("round trip: %+v / %v", got, err)
	}
	if s := got.SourceOf("a"); s == nil || s.Commit != rep.Provenance[0].Commit {
		t.Fatalf("source: %+v", s)
	}

	// 旧基线没有来源：照常读取与比较，说明中标出未记录。
	legacy := filepath.Join(dir, "legacy.json")
	if err := os.WriteFile(legacy, []byte(`{"started_at":"2026-11-16T06:58:30Z","judge":"codex/gpt-6.1-sol:high","cases":[{"name":"a","trials":3,"passed":3,"pass_rate":1}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	old, err := LoadReport(legacy)
	if err != nil || old.Provenance != nil || old.SourceOf("a") != nil {
		t.Fatalf("legacy: %+v / %v", old, err)
	}
	notes := strings.Join(ProvenanceNotes(old, rep), "\n")
	if !strings.Contains(notes, "基线来自 未记录（旧格式）") || !strings.Contains(notes, "本次 80722a9d5746（含未提交改动） 2026-11-22") ||
		!strings.Contains(notes, "基线没有记录所用模型") {
		t.Fatal(notes)
	}
	// 双方都没有来源（旧报告之间的比较）时不加说明，输出与以前一致。
	if n := ProvenanceNotes(old, old); n != nil {
		t.Fatalf("legacy notes: %v", n)
	}
}

func TestModelDrift(t *testing.T) {
	base := &Report{Provenance: []Provenance{{Date: day1, Commit: "aaaa", Models: lite("doubao-seed-2-1-lite-251015")}}}
	same := &Report{Provenance: []Provenance{{Date: day2, Commit: "bbbb", Models: lite("doubao-seed-2-1-lite-251015")}}}
	if w := ModelDrift(base, same); w != "" {
		t.Fatalf("same models: %s", w)
	}
	notes := ProvenanceNotes(base, same)
	if len(notes) != 1 || notes[0] != "来源：基线来自 aaaa 2026-11-22，模型 ark/doubao-seed-2-1-lite（doubao-seed-2-1-lite-251015）、评分 codex/gpt-6.1-sol:high；本次 bbbb 2026-11-28，模型 ark/doubao-seed-2-1-lite（doubao-seed-2-1-lite-251015）、评分 codex/gpt-6.1-sol:high。" {
		t.Fatalf("notes: %q", notes)
	}
	// 引用相同、提供商回报的版本不同：同样提醒。
	drift := &Report{Provenance: []Provenance{{Date: day2, Commit: "bbbb", Models: lite("doubao-seed-2-1-lite-251128")}}}
	w := ModelDrift(base, drift)
	if !strings.Contains(w, "模型不同") || !strings.Contains(w, "251015") || !strings.Contains(w, "251128") || !strings.Contains(w, "make eval-ab") {
		t.Fatal(w)
	}
	md := drift.Markdown(base, []string{"a: pass rate 1.00 → 0.33"})
	if !strings.Contains(md, "来源：基线来自 aaaa") || !strings.Contains(md, "模型漂移") {
		t.Fatal(md)
	}
}

func TestMergeBaselineProvenance(t *testing.T) {
	a := Provenance{Date: day1, Commit: "aaaa", Models: lite("v1")}
	b := Provenance{Date: day2, Commit: "bbbb", Models: lite("v2")}
	full := &Report{Provenance: []Provenance{a}, Cases: []CaseResult{{Name: "x"}, {Name: "y"}, {Name: "z"}}}
	// 只更新 y：y 记在本次名下，其余沿用原基线的来源。
	partial := &Report{Baseline: "b.json", Provenance: []Provenance{b}, Cases: []CaseResult{{Name: "y"}}}
	merged, _ := MergeBaseline(full, partial)
	if merged.Baseline != "" || len(merged.Provenance) != 2 {
		t.Fatalf("merged: %+v", merged)
	}
	if s := merged.SourceOf("y"); s == nil || s.Commit != "bbbb" {
		t.Fatalf("y: %+v", s)
	}
	if s := merged.SourceOf("x"); s == nil || s.Commit != "aaaa" || !reflect.DeepEqual(s.Cases, []string{"x", "z"}) {
		t.Fatalf("x: %+v", s)
	}
	if d := describe(merged); !strings.Contains(d, "bbbb 2026-11-28（1 个用例）、aaaa 2026-11-22（2 个用例）") {
		t.Fatal(d)
	}
	// 再整体更新一次：只剩一个来源，省略用例清单。
	again, _ := MergeBaseline(merged, &Report{Provenance: []Provenance{b}, Cases: []CaseResult{{Name: "x"}, {Name: "y"}, {Name: "z"}}})
	if len(again.Provenance) != 1 || again.Provenance[0].Cases != nil || again.Provenance[0].Commit != "bbbb" {
		t.Fatalf("again: %+v", again.Provenance)
	}
	// 旧基线没有来源：保留的用例来源未知，本次的来源只认领本次写入的用例。
	legacy := &Report{Cases: []CaseResult{{Name: "x"}, {Name: "y"}}}
	mixed, _ := MergeBaseline(legacy, partial)
	if len(mixed.Provenance) != 1 || !reflect.DeepEqual(mixed.Provenance[0].Cases, []string{"y"}) || mixed.SourceOf("x") != nil {
		t.Fatalf("mixed: %+v", mixed.Provenance)
	}
	// 因评测设施失败而保留原值的用例同样沿用原来源。
	infra := &Report{Provenance: []Provenance{b}, Cases: []CaseResult{{Name: "x"}, {Name: "y", InfraErrors: 1}, {Name: "z"}}}
	kept, skipped := MergeBaseline(full, infra)
	if !reflect.DeepEqual(skipped, []string{"y"}) || kept.SourceOf("y").Commit != "aaaa" || kept.SourceOf("x").Commit != "bbbb" {
		t.Fatalf("infra: %+v", kept.Provenance)
	}
}

func TestBaseCommit(t *testing.T) {
	if _, _, err := BaseCommit(&Report{}); err == nil {
		t.Fatal("legacy baseline should have no commit")
	}
	kernel := &Report{Provenance: []Provenance{{Date: day1, Commit: "aaaa"}}}
	c, note, err := BaseCommit(kernel)
	if err != nil || c != "aaaa" || note != "" {
		t.Fatalf("%s %q %v", c, note, err)
	}
	another := &Report{Provenance: []Provenance{{Date: day2, Commit: "bbbb", Dirty: true, Cases: []string{"y"}}, {Date: day1, Commit: "aaaa"}}}
	c, note, err = BaseCommit(kernel, another)
	if err != nil || c != "bbbb" || !strings.Contains(note, "2 个提交") || !strings.Contains(note, "未提交的改动") {
		t.Fatalf("%s %q %v", c, note, err)
	}
}

// servedModel 回报带版本的模型 ID，并支持嵌入。
type servedModel struct{}

func (servedModel) Generate(_ context.Context, req *model.Request, _ func(model.Delta)) (*model.Response, error) {
	if req.Model == "broken" {
		return nil, context.DeadlineExceeded
	}
	return &model.Response{Model: req.Model + "-251015"}, nil
}

func (servedModel) Embed(context.Context, string, []string) ([][]float32, error) { return nil, nil }

func TestModelLog(t *testing.T) {
	gw := model.NewGateway()
	gw.Register("p", servedModel{})
	l := newModelLog(gw)
	ctx := context.Background()
	for range 2 {
		if _, err := l.Generate(ctx, &model.Request{Model: "p/m"}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := l.Generate(ctx, &model.Request{Model: "p/broken"}, nil); err == nil {
		t.Fatal("want error")
	}
	if _, err := l.judge().Generate(ctx, &model.Request{Model: "p/m"}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Embed(ctx, "p/e", nil); err != nil {
		t.Fatal(err)
	}
	want := []ModelUse{
		{Ref: "p/broken", Calls: 1},
		{Ref: "p/e", Calls: 1},
		{Ref: "p/m", Served: []string{"m-251015"}, Calls: 2},
		{Ref: "p/m", Served: []string{"m-251015"}, Calls: 1, Judge: true},
	}
	if got := l.used(); !reflect.DeepEqual(got, want) {
		t.Fatalf("used:\n%+v\nwant\n%+v", got, want)
	}
	if got := modelNames([]Provenance{{Models: want}}); strings.Join(got, ",") != "p/broken,p/e,p/m（m-251015）,评分 p/m（m-251015）" {
		t.Fatalf("names: %v", got)
	}
}

func TestGitRevision(t *testing.T) {
	if c, _ := GitRevision(t.TempDir()); c != "" {
		t.Fatalf("not a repo: %q", c)
	}
	dir := t.TempDir()
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir, "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	git("init", "-q")
	if err := os.WriteFile(filepath.Join(dir, "a.yaml"), []byte("a"), 0o644); err != nil {
		t.Fatal(err)
	}
	git("add", ".")
	git("commit", "-q", "-m", "a")
	head, err := exec.Command("git", "-C", dir, "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatal(err)
	}
	if c, dirty := GitRevision(dir); c != strings.TrimSpace(string(head)) || dirty {
		t.Fatalf("clean: %q %v", c, dirty)
	}
	// 未跟踪的用例文件同样改变评测结果，算作未提交的改动。
	if err := os.WriteFile(filepath.Join(dir, "b.yaml"), []byte("b"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, dirty := GitRevision(dir); !dirty {
		t.Fatal("untracked file not dirty")
	}
}
