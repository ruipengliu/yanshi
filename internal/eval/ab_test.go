package eval

import (
	"strings"
	"testing"
)

func TestClassifyAB(t *testing.T) {
	good := func(name string) CaseResult {
		return CaseResult{Name: name, Trials: 3, Passed: 3, PassRate: 1, JudgeAvg: new(5.0)}
	}
	bad := func(name string, judge float64) CaseResult {
		return CaseResult{Name: name, Trials: 3, Passed: 1, PassRate: 1.0 / 3, JudgeAvg: new(judge)}
	}
	baseline := &Report{Cases: []CaseResult{good("both"), good("judge-only-current"), good("code"), good("not-run"), good("skipped"), good("fine")}}
	current := &Report{Cases: []CaseResult{bad("both", 5), bad("judge-only-current", 3), bad("code", 5), bad("not-run", 5), bad("skipped", 5), good("fine")}}
	// 对照提交（同一模型）：both 同样掉了通过率；judge-only-current 只掉通过率、评分正常；code 正常；
	// not-run 不在对照中（新用例或改了名）；skipped 在对照中被跳过。fine 在对照中回归不影响归类。
	sk := good("skipped")
	sk.Skipped = "requires sandbox"
	base := MergeReports(
		&Report{Cases: []CaseResult{bad("both", 5), bad("judge-only-current", 5)}},
		&Report{Cases: []CaseResult{good("code"), sk, bad("fine", 1), good("both")}},
	)
	if len(base.Cases) != 5 {
		t.Fatalf("merged base: %+v", base.Cases)
	}
	got := map[string]ABCase{}
	for _, c := range ClassifyAB(baseline, base, current) {
		got[c.Case] = c
	}
	want := map[string]ABClass{"both": ABBoth, "judge-only-current": ABCurrentOnly, "code": ABCurrentOnly, "not-run": ABNoBase, "skipped": ABNoBase}
	if len(got) != len(want) {
		t.Fatalf("cases: %+v", got)
	}
	for name, class := range want {
		if got[name].Class != class {
			t.Errorf("%s: %v, want %v (%+v)", name, got[name].Class, class, got[name])
		}
	}
	if c := got["judge-only-current"]; len(c.Current) != 2 || len(c.Base) != 1 {
		t.Fatalf("details: %+v", c)
	}
	md := ABMarkdown(baseline, base, current, ClassifyAB(baseline, base, current))
	code := strings.Index(md, "## 只在当前回归（代码）：2")
	both := strings.Index(md, "## 两边都回归（模型或波动）：1")
	if code < 0 || both < code || !strings.Contains(md, "## 对照提交未运行，无法区分：2") ||
		!strings.Contains(md, "  - 当前：pass rate 1.00 → 0.33") || !strings.Contains(md, "  - 对照：pass rate 1.00 → 0.33") {
		t.Fatal(md)
	}
	if md := ABMarkdown(baseline, base, &Report{Cases: []CaseResult{good("both")}}, nil); !strings.Contains(md, "没有回归") {
		t.Fatal(md)
	}
}
