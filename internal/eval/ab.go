package eval

import (
	"fmt"
	"slices"
	"strings"
)

// ABClass 是 A/B 对照中一个回归用例的归类（make eval-ab，docs/guides/evaluation.md）。
type ABClass int

const (
	// ABBoth：在对照提交上用同一模型也回归了，回归来自模型漂移或波动，而不是两次提交之间的代码。
	ABBoth ABClass = iota
	// ABCurrentOnly：只在当前代码上回归，来自代码。
	ABCurrentOnly
	// ABNoBase：对照提交没有运行这个用例（不存在、被跳过），无法区分。
	ABNoBase
)

func (c ABClass) String() string {
	return [...]string{"两边都回归（模型或波动）", "只在当前回归（代码）", "对照提交未运行，无法区分"}[c]
}

// ABCase 是一个回归用例的对照结果：Current 是当前相对基线的回归，Base 是对照提交相对同一基线的回归。
type ABCase struct {
	Case          string
	Class         ABClass
	Current, Base []string
}

// ClassifyAB 把 current 相对 baseline 的每个回归用例，按对照提交的结果 base（相对同一基线）归类。
// 同一用例的各回归项（Regression.Kind）都要在对照中出现才算两边都回归：只要有一项是当前独有的就归为代码。
func ClassifyAB(baseline, base, current *Report) []ABCase {
	ran := map[string]bool{}
	for _, c := range base.Cases {
		if c.Skipped == "" {
			ran[c.Name] = true
		}
	}
	baseKinds := map[string]map[string]bool{}
	baseLines := map[string][]string{}
	for _, r := range Regressions(baseline, base) {
		if baseKinds[r.Case] == nil {
			baseKinds[r.Case] = map[string]bool{}
		}
		baseKinds[r.Case][r.Kind] = true
		baseLines[r.Case] = append(baseLines[r.Case], r.Detail)
	}
	var out []ABCase
	idx := map[string]int{}
	for _, r := range Regressions(baseline, current) {
		i, ok := idx[r.Case]
		if !ok {
			i = len(out)
			idx[r.Case] = i
			out = append(out, ABCase{Case: r.Case, Class: ABBoth, Base: baseLines[r.Case]})
			if !ran[r.Case] {
				out[i].Class = ABNoBase
			}
		}
		out[i].Current = append(out[i].Current, r.Detail)
		if out[i].Class == ABBoth && !baseKinds[r.Case][r.Kind] {
			out[i].Class = ABCurrentOnly
		}
	}
	return out
}

// MergeReports 把同一次运行的多份报告（make eval 每个用例集一份）并成一份，供按用例名查找。
func MergeReports(reports ...*Report) *Report {
	out := &Report{}
	seen := map[string]bool{}
	for _, r := range reports {
		out.Provenance = append(out.Provenance, r.Provenance...)
		for _, c := range r.Cases {
			if !seen[c.Name] {
				seen[c.Name] = true
				out.Cases = append(out.Cases, c)
			}
		}
	}
	return out
}

// ABMarkdown 是 A/B 对照的人读结果：先按归类列出回归用例，代码回归在前。
func ABMarkdown(baseline, base, current *Report, cases []ABCase) string {
	var b strings.Builder
	fmt.Fprintf(&b, "来源：基线来自 %s；对照提交 %s；当前 %s。\n\n", describe(baseline), describe(base), describe(current))
	if b1, c1 := modelNames(base.Provenance), modelNames(current.Provenance); len(b1) > 0 && len(c1) > 0 && !slices.Equal(b1, c1) {
		b.WriteString("注意：对照提交与当前用的模型不同，归类不可靠。\n\n")
	}
	if len(cases) == 0 {
		b.WriteString("当前相对基线没有回归。\n")
		return b.String()
	}
	for _, class := range []ABClass{ABCurrentOnly, ABNoBase, ABBoth} {
		var in []ABCase
		for _, c := range cases {
			if c.Class == class {
				in = append(in, c)
			}
		}
		if len(in) == 0 {
			continue
		}
		fmt.Fprintf(&b, "## %s：%d\n\n", class, len(in))
		slices.SortFunc(in, func(x, y ABCase) int { return strings.Compare(x.Case, y.Case) })
		for _, c := range in {
			fmt.Fprintf(&b, "- **%s**\n", c.Case)
			for _, l := range c.Current {
				fmt.Fprintf(&b, "  - 当前：%s\n", strings.TrimPrefix(l, c.Case+": "))
			}
			for _, l := range c.Base {
				fmt.Fprintf(&b, "  - 对照：%s\n", strings.TrimPrefix(l, c.Case+": "))
			}
		}
		b.WriteString("\n")
	}
	return b.String()
}
