package eval

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	"yanshi/internal/model"
)

// Provenance 记录一组用例结果出自哪个提交、实际调用了哪些模型（docs/guides/evaluation.md）。
// 同一模型名下的回归可能来自提供商一侧的漂移，比较时据此提醒读者，并给 eval-ab 提供默认的对照提交。
type Provenance struct {
	Date time.Time `json:"date"`
	// Commit 为空表示不在 git 工作区中运行；Dirty 表示运行时有未提交的改动，提交并不能完全复现结果。
	Commit string `json:"commit,omitempty"`
	Dirty  bool   `json:"dirty,omitempty"`
	// Models 是实际发出的模型调用（含评分模型与嵌入模型），按引用排序。
	Models []ModelUse `json:"models,omitempty"`
	// Endpoints 是用到的提供商的 base URL（不含密钥）。
	Endpoints map[string]string `json:"endpoints,omitempty"`
	// Cases 是出自这一来源的用例；为空时指其余全部用例。基线分次更新（-case）时才会有多个来源。
	Cases []string `json:"cases,omitempty"`
}

// ModelUse 是一个模型引用上的调用：Served 是提供商在响应中回报的模型 ID（通常带版本），比引用更能看出模型是否换过。
type ModelUse struct {
	Ref    string   `json:"ref"`
	Served []string `json:"served,omitempty"`
	Calls  int      `json:"calls"`
	Judge  bool     `json:"judge,omitempty"`
}

// SourceOf 返回用例结果的来源；旧报告或来源未记录时为 nil。
func (r *Report) SourceOf(name string) *Provenance {
	var rest *Provenance
	for i := range r.Provenance {
		p := &r.Provenance[i]
		if len(p.Cases) == 0 {
			if rest == nil {
				rest = p
			}
		} else if slices.Contains(p.Cases, name) {
			return p
		}
	}
	return rest
}

// mergeProvenance 给合并后的每个用例找到来源：本次写入的（written）出自 current，其余出自 baseline。
// 只有一个来源且覆盖全部用例时省略用例清单。来源按时间从近到远排列。
func mergeProvenance(baseline, current, merged *Report, written map[string]bool) []Provenance {
	var order []*Provenance
	cases := map[*Provenance][]string{}
	unknown := false
	for _, c := range merged.Cases {
		var src *Provenance
		if written[c.Name] {
			src = current.SourceOf(c.Name)
		} else if baseline != nil {
			src = baseline.SourceOf(c.Name)
		}
		if src == nil {
			unknown = true
			continue
		}
		if _, ok := cases[src]; !ok {
			order = append(order, src)
		}
		cases[src] = append(cases[src], c.Name)
	}
	var out []Provenance
	for _, src := range order {
		p := *src
		p.Cases = cases[src]
		out = append(out, p)
	}
	// 最近的来源在前。
	slices.SortStableFunc(out, func(a, b Provenance) int { return b.Date.Compare(a.Date) })
	if len(out) == 1 && !unknown {
		out[0].Cases = nil
	}
	return out
}

// ProvenanceNotes 是比较输出开头的来源说明；模型不同时附上提醒：回归可能来自模型漂移而不是代码。
func ProvenanceNotes(baseline, current *Report) []string {
	if len(current.Provenance) == 0 && (baseline == nil || len(baseline.Provenance) == 0) {
		return nil
	}
	line := "来源：本次 " + describe(current)
	if baseline != nil {
		line = "来源：基线来自 " + describe(baseline) + "；本次 " + describe(current)
	}
	notes := []string{line + "。"}
	if w := ModelDrift(baseline, current); w != "" {
		notes = append(notes, w)
	}
	return notes
}

// ModelDrift 在基线与本次的模型不同、或基线没有记录模型时返回提醒，否则返回空串。
func ModelDrift(baseline, current *Report) string {
	if baseline == nil || len(current.Provenance) == 0 {
		return ""
	}
	b, c := modelNames(baseline.Provenance), modelNames(current.Provenance)
	switch {
	case len(b) == 0:
		return "注意：基线没有记录所用模型，无法判断回归是否来自模型漂移；可用 make eval-ab BASE=<提交> 在旧提交上用同一模型对照。"
	case !slices.Equal(b, c):
		return fmt.Sprintf("注意：基线与本次的模型不同（基线 %s；本次 %s），回归可能来自模型漂移而非代码；可用 make eval-ab 在基线的提交上用同一模型对照。",
			strings.Join(b, "、"), strings.Join(c, "、"))
	}
	return ""
}

func describe(r *Report) string {
	if len(r.Provenance) == 0 {
		return "未记录（旧格式）"
	}
	var parts []string
	for _, p := range r.Provenance {
		s := "提交未知"
		if p.Commit != "" {
			s = shortCommit(p.Commit)
		}
		if p.Dirty {
			s += "（含未提交改动）"
		}
		if !p.Date.IsZero() {
			s += " " + p.Date.Format(time.DateOnly)
		}
		if len(r.Provenance) > 1 {
			s += fmt.Sprintf("（%d 个用例）", len(r.provenanceCases(p)))
		}
		parts = append(parts, s)
	}
	out := strings.Join(parts, "、")
	if m := modelNames(r.Provenance); len(m) > 0 {
		out += "，模型 " + strings.Join(m, "、")
	}
	return out
}

// provenanceCases 是归到 p 名下的用例（p 没有用例清单时为其余用例）。
func (r *Report) provenanceCases(p Provenance) []string {
	if len(p.Cases) > 0 {
		return p.Cases
	}
	var out []string
	for _, c := range r.Cases {
		if s := r.SourceOf(c.Name); s != nil && len(s.Cases) == 0 {
			out = append(out, c.Name)
		}
	}
	return out
}

// modelNames 把各来源的模型并成"引用（回报的模型 ID）"，排序后用于比较与显示；评分模型标注"评分"。
func modelNames(ps []Provenance) []string {
	served := map[string]map[string]bool{}
	for _, p := range ps {
		for _, m := range p.Models {
			ref := m.Ref
			if m.Judge {
				ref = "评分 " + ref
			}
			if served[ref] == nil {
				served[ref] = map[string]bool{}
			}
			for _, s := range m.Served {
				served[ref][s] = true
			}
		}
	}
	var out []string
	for _, ref := range slices.Sorted(maps.Keys(served)) {
		ids := slices.Sorted(maps.Keys(served[ref]))
		_, short, _ := strings.Cut(ref, "/")
		if len(ids) == 0 || len(ids) == 1 && ids[0] == short {
			out = append(out, ref)
		} else {
			out = append(out, ref+"（"+strings.Join(ids, "、")+"）")
		}
	}
	return out
}

func shortCommit(c string) string {
	if len(c) > 12 {
		return c[:12]
	}
	return c
}

// BaseCommit 是基线记录的提交，作为 eval-ab 默认的对照提交：基线分次更新、来自多个提交时取最近的一个，
// 并在 note 中说明；有未提交改动时同样说明，此时检出该提交并不能完全复现基线。
func BaseCommit(baselines ...*Report) (commit, note string, err error) {
	var latest *Provenance
	seen := map[string]bool{}
	dirty := false
	for _, b := range baselines {
		for i := range b.Provenance {
			p := &b.Provenance[i]
			if p.Commit == "" {
				continue
			}
			seen[p.Commit] = true
			dirty = dirty || p.Dirty
			if latest == nil || p.Date.After(latest.Date) {
				latest = p
			}
		}
	}
	if latest == nil {
		return "", "", fmt.Errorf("baseline records no commit (older format); pass BASE=<commit>")
	}
	var notes []string
	if len(seen) > 1 {
		notes = append(notes, fmt.Sprintf("基线来自 %d 个提交，取最近的 %s；需要其他提交时指定 BASE", len(seen), shortCommit(latest.Commit)))
	}
	if dirty {
		notes = append(notes, "基线运行时有未提交的改动，检出提交不能完全复现基线")
	}
	return latest.Commit, strings.Join(notes, "；"), nil
}

// GitRevision 返回 dir 所在 git 工作区的 HEAD 与是否有未提交的改动（含未跟踪、未忽略的文件）；不在 git 中时为空。
func GitRevision(dir string) (commit string, dirty bool) {
	out, err := exec.Command("git", "-C", dir, "rev-parse", "HEAD").Output()
	if err != nil {
		return "", false
	}
	status, err := exec.Command("git", "-C", dir, "status", "--porcelain").Output()
	return strings.TrimSpace(string(out)), err != nil || len(strings.TrimSpace(string(status))) > 0
}

// modelLog 包在评测的模型网关外，记下实际发出的模型调用与提供商回报的模型 ID。
type modelLog struct {
	next *model.Gateway
	mu   sync.Mutex
	uses map[modelKey]*ModelUse
}

type modelKey struct {
	ref   string
	judge bool
}

func newModelLog(next *model.Gateway) *modelLog {
	return &modelLog{next: next, uses: map[modelKey]*ModelUse{}}
}

func (l *modelLog) Generate(ctx context.Context, req *model.Request, onDelta func(model.Delta)) (*model.Response, error) {
	resp, err := l.next.Generate(ctx, req, onDelta)
	l.record(req.Model, false, resp)
	return resp, err
}

func (l *modelLog) Embed(ctx context.Context, ref string, texts []string) ([][]float32, error) {
	v, err := l.next.Embed(ctx, ref, texts)
	l.record(ref, false, nil)
	return v, err
}

// judge 是评分模型的调用：单独记录，评分模型变了同样会让评分回归。
func (l *modelLog) judge() model.Provider { return judgeLog{l} }

type judgeLog struct{ l *modelLog }

func (j judgeLog) Generate(ctx context.Context, req *model.Request, onDelta func(model.Delta)) (*model.Response, error) {
	resp, err := j.l.next.Generate(ctx, req, onDelta)
	j.l.record(req.Model, true, resp)
	return resp, err
}

func (l *modelLog) record(ref string, judge bool, resp *model.Response) {
	l.mu.Lock()
	defer l.mu.Unlock()
	k := modelKey{ref, judge}
	u := l.uses[k]
	if u == nil {
		u = &ModelUse{Ref: ref, Judge: judge}
		l.uses[k] = u
	}
	u.Calls++
	if resp != nil && resp.Model != "" && !slices.Contains(u.Served, resp.Model) {
		u.Served = append(u.Served, resp.Model)
		slices.Sort(u.Served)
	}
}

func (l *modelLog) used() []ModelUse {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []ModelUse
	for _, u := range l.uses {
		out = append(out, *u)
	}
	slices.SortFunc(out, func(a, b ModelUse) int {
		return cmp.Or(strings.Compare(a.Ref, b.Ref), cmp.Compare(boolInt(a.Judge), boolInt(b.Judge)))
	})
	return out
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
