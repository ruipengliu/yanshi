package main

import (
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	"yanshi/internal/commandconfig"

	"yanshi/internal/eval"
	"yanshi/internal/model"
)

// stampProvenance 补上评测本身不读的来源：当前提交与用到的提供商地址（m4-eval.md §4）。
func stampProvenance(rep *eval.Report) {
	if len(rep.Provenance) == 0 {
		return
	}
	p := &rep.Provenance[0]
	p.Commit, p.Dirty = eval.GitRevision(".")
	if p.Commit == "" {
		// 经 dev 同步到 Mac mini 的源码不含 .git，dev 从本机的工作区传入提交与是否有未提交的改动。
		p.Commit, p.Dirty = os.Getenv("YANSHI_SOURCE_COMMIT"), os.Getenv("YANSHI_SOURCE_DIRTY") != ""
	}
	used := map[string]bool{}
	for _, m := range p.Models {
		if name, _, err := model.SplitRef(m.Ref); err == nil {
			used[name] = true
		}
	}
	for _, e := range commandconfig.OpenAIEndpoints() {
		if used[e.Name] {
			if p.Endpoints == nil {
				p.Endpoints = map[string]string{}
			}
			// 基线随仓库提交：去掉地址中可能带的凭据与查询参数。
			base := e.Base
			if u, err := url.Parse(base); err == nil {
				u.User, u.RawQuery = nil, ""
				base = u.String()
			}
			p.Endpoints[e.Name] = base
		}
	}
}

// evalABCmd 是 make eval-ab 的两步（scripts/eval-ab.sh，m4-eval.md §4）：
//
//	yanshi-eval eval-ab -print-base <基线文件>...                       打印基线记录的提交（默认的对照提交）
//	yanshi-eval eval-ab -base <目录> -current <目录> [-base-commit <提交>]  把当前的回归按对照提交的结果归类
//
// 目录是 yanshi-eval eval -out 的输出目录（每个用例集一份 <时间>/report.json）。当前的报告记着它比较的基线，
// 对照提交的结果与同一基线比较；有只在当前回归或无法区分的用例时以非零状态退出。
func evalABCmd(args []string) error {
	fs := flag.NewFlagSet("eval-ab", flag.ExitOnError)
	printBase := fs.Bool("print-base", false, "打印基线文件（位置参数）记录的提交")
	baseDir := fs.String("base", "", "对照提交的评测输出目录")
	currentDir := fs.String("current", "", "当前代码的评测输出目录")
	baseCommit := fs.String("base-commit", "", "对照提交（旧版本的报告没有记录来源时用于显示）")
	_ = fs.Parse(args)
	if *printBase {
		var baselines []*eval.Report
		for _, p := range fs.Args() {
			b, err := eval.LoadReport(p)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			baselines = append(baselines, b)
		}
		commit, note, err := eval.BaseCommit(baselines...)
		if err != nil {
			return err
		}
		if note != "" {
			fmt.Fprintln(os.Stderr, note)
		}
		fmt.Println(commit)
		return nil
	}
	if *baseDir == "" || *currentDir == "" {
		return errors.New("eval-ab: -base and -current are required (or -print-base)")
	}
	bases, err := loadReports(*baseDir)
	if err != nil {
		return err
	}
	base := eval.MergeReports(bases...)
	if len(base.Provenance) == 0 && *baseCommit != "" {
		base.Provenance = []eval.Provenance{{Commit: *baseCommit}}
	}
	currents, err := loadReports(*currentDir)
	if err != nil {
		return err
	}
	unresolved := 0
	for _, cur := range currents {
		if cur.Baseline == "" {
			return errors.New("eval-ab: current report records no baseline (built from an older yanshi?)")
		}
		baseline, err := eval.LoadReport(cur.Baseline)
		if err != nil {
			return fmt.Errorf("eval-ab: baseline: %w", err)
		}
		cases := eval.ClassifyAB(baseline, base, cur)
		for _, c := range cases {
			if c.Class != eval.ABBoth {
				unresolved++
			}
		}
		fmt.Printf("# A/B：%s\n\n%s\n", cur.Baseline, eval.ABMarkdown(baseline, base, cur, cases))
	}
	if unresolved > 0 {
		return fmt.Errorf("%d regressed case(s) not explained by the base commit", unresolved)
	}
	return nil
}

// loadReports 读取 yanshi-eval eval -out 目录下各次运行的 report.json（按时间排序）。
func loadReports(dir string) ([]*eval.Report, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*", "report.json"))
	if err != nil {
		return nil, err
	}
	if len(paths) == 0 {
		return nil, fmt.Errorf("eval-ab: no report.json under %s", dir)
	}
	var out []*eval.Report
	for _, p := range paths {
		r, err := eval.LoadReport(p)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		out = append(out, r)
	}
	return out, nil
}
