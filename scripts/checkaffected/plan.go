package main

import (
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"strings"
)

func buildPlan(files []string, pkgs []pkgInfo, module string) plan {
	if len(files) == 0 {
		return plan{docsOnly: true}
	}
	prefix := module + "/"
	var p plan
	prodChanged := map[string]bool{}
	testOnlyChanged := map[string]bool{}
	allNonDoc := false
	cmdShardsTest := false

	for _, f := range files {
		f = filepath.ToSlash(strings.TrimPrefix(f, "./"))
		if f == "cmd/yanshi/shards_test.go" {
			cmdShardsTest = true
		}
		switch {
		case strings.HasPrefix(f, "docs/formal-verification/"):
			p.formalNote = true
		case isPureDocOrMeta(f):
			// 仅触发文档引用检查。
		case f == "go.mod" || f == "go.sum" || f == "docker-compose.yml":
			allNonDoc = true
			p.fullCheck = true
		case f == "buf.yaml" || f == "buf.gen.yaml" || strings.HasPrefix(f, "proto/") || strings.HasPrefix(f, "api/"):
			allNonDoc = true
			p.needLintGo = true
			p.needBufLint = true
			p.needWeb = true
			if strings.HasPrefix(f, "api/") {
				if pkg, ok := matchLongestPkg(f, pkgs); ok {
					prodChanged[pkg.ImportPath] = true
				}
			}
		case strings.HasPrefix(f, "sdk/web/"):
			allNonDoc = true
			p.needLintGo = true
			p.needWeb = true
			p.needNode = true
			p.e2eWebOnly = true
		case strings.HasPrefix(f, "internal/extensions/console/"):
			allNonDoc = true
			p.needLintGo = true
			p.needWeb = true
			p.needNode = true
			p.e2eWebOnly = true
			markFileInPkg(f, pkgs, prodChanged, testOnlyChanged)
		case strings.HasPrefix(f, "deploy/observability/") || f == "scripts/check-observability.sh":
			allNonDoc = true
			p.needLintGo = true
			p.needObservability = true
		case strings.HasPrefix(f, "deploy/sandbox/"):
			allNonDoc = true
			p.needLintGo = true
			p.needDocker = true
			testOnlyChanged[prefix+"internal/kernel/sandbox/docker"] = true
		case strings.HasPrefix(f, "deploy/") || (strings.HasPrefix(f, "scripts/") && strings.HasSuffix(f, ".sh")) || strings.HasPrefix(f, "sdk/python/"):
			allNonDoc = true
			p.needLintGo = true
		case f == "Makefile":
			allNonDoc = true
			p.needLintGo = true
			for _, pkg := range pkgs {
				if strings.HasPrefix(pkg.ImportPath, prefix+"scripts/") {
					testOnlyChanged[pkg.ImportPath] = true
				}
			}
		case f == "pricing.yaml":
			allNonDoc = true
			p.needLintGo = true
			testOnlyChanged[prefix+"internal/kernel/usage"] = true
			testOnlyChanged[prefix+"cmd/yanshi"] = true
		case strings.HasPrefix(f, "testdata/"):
			allNonDoc = true
			p.needLintGo = true
			p.e2eFull = true
			testOnlyChanged[prefix+"cmd/yanshi"] = true
			testOnlyChanged[prefix+"internal/kernel/replay"] = true
			testOnlyChanged[prefix+"internal/testkit/e2e"] = true
		default:
			if markFileInPkg(f, pkgs, prodChanged, testOnlyChanged) {
				allNonDoc = true
				p.needLintGo = true
			} else {
				allNonDoc = true
				p.fullCheck = true
			}
		}
	}

	if !allNonDoc {
		p.docsOnly = true
		return p
	}

	simPkg := prefix + "internal/testkit/sim"
	e2ePkg := prefix + "internal/testkit/e2e"
	if p.fullCheck {
		p.needLintGo = true
		p.needBufLint = true
		p.needWeb = true
		p.needPG = true
		p.needS3 = true
		p.needDocker = true
		p.needNode = true
		p.needSim = true
		p.e2eFull = true
		for _, pkg := range pkgs {
			if pkg.ImportPath == simPkg {
				continue
			}
			p.racePkgs = append(p.racePkgs, toRelPkg(pkg.ImportPath, module))
		}
		sort.Strings(p.racePkgs)
		p.racePkgs = prioritizeLongPkgs(p.racePkgs)
		return p
	}

	prodClosure := closeReverseDeps(pkgs, prefix, prodChanged)
	affected := map[string]bool{}
	for pkg := range prodClosure {
		affected[pkg] = true
	}
	for pkg := range testOnlyChanged {
		affected[pkg] = true
	}
	for _, pkg := range pkgs {
		for _, imp := range slices.Concat(pkg.TestImports, pkg.XTestImports) {
			if prodClosure[imp] {
				affected[pkg.ImportPath] = true
				break
			}
		}
	}

	if affected[simPkg] {
		delete(affected, simPkg)
		p.needSim = true
	}
	if affected[e2ePkg] {
		p.e2eFull = true
	}

	isPurePGImpl := func(name string) bool {
		return name == prefix+"internal/platform/pg" ||
			strings.HasPrefix(name, prefix+"internal/platform/pg/") ||
			strings.Contains(name, "/pg")
	}
	if p.needSim && !p.fullCheck && len(prodChanged) > 0 && !prodChanged[simPkg] && !testOnlyChanged[simPkg] {
		onlyPG := true
		for pkg := range prodChanged {
			if !isPurePGImpl(pkg) {
				onlyPG = false
				break
			}
		}
		p.simPGOnly = onlyPG
	}

	active := map[string]bool{}
	for pkg := range prodClosure {
		active[pkg] = true
	}
	for pkg := range testOnlyChanged {
		active[pkg] = true
	}

	isPGPkg := func(name string) bool {
		return name == prefix+"internal/platform/pg" ||
			strings.HasPrefix(name, prefix+"internal/platform/pg/") ||
			strings.Contains(name, "/pg") ||
			name == prefix+"internal/platform/shard" ||
			name == prefix+"internal/kernel/wiring" ||
			name == prefix+"internal/testkit/deploytest"
	}
	for name := range active {
		if isPGPkg(name) {
			p.needPG = true
			break
		}
	}
	if p.needSim || p.e2eFull || prodChanged[prefix+"cmd/yanshi"] || cmdShardsTest {
		p.needPG = true
	}
	if p.e2eFull || active[prefix+"internal/kernel/artifact/s3blob"] || active[prefix+"internal/kernel/artifact"] || active[prefix+"internal/kernel/wiring"] {
		p.needS3 = true
	}
	if p.e2eFull || active[prefix+"internal/kernel/sandbox"] || active[prefix+"internal/kernel/sandbox/docker"] {
		p.needDocker = true
	}
	if p.needWeb || p.e2eFull {
		p.needNode = true
	}
	if p.e2eFull && p.needNode {
		p.needWeb = true
	}

	for pkg := range affected {
		p.racePkgs = append(p.racePkgs, toRelPkg(pkg, module))
	}
	sort.Strings(p.racePkgs)
	p.racePkgs = prioritizeLongPkgs(p.racePkgs)
	return p
}

func closeReverseDeps(pkgs []pkgInfo, prefix string, prodChanged map[string]bool) map[string]bool {
	revProd := map[string][]string{}
	for _, pkg := range pkgs {
		for _, imp := range pkg.Imports {
			if strings.HasPrefix(imp, prefix) {
				revProd[imp] = append(revProd[imp], pkg.ImportPath)
			}
		}
	}
	closure := map[string]bool{}
	var queue []string
	for pkg := range prodChanged {
		if !closure[pkg] {
			closure[pkg] = true
			queue = append(queue, pkg)
		}
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, dep := range revProd[cur] {
			if !closure[dep] {
				closure[dep] = true
				queue = append(queue, dep)
			}
		}
	}
	return closure
}

// prioritizeLongPkgs 按最长耗时优先（LPT）将耗时最长的包前置，避免后半程单包独跑导致其余核心闲置。
func prioritizeLongPkgs(pkgs []string) []string {
	order := []string{
		"./internal/testkit/e2e",
		"./internal/kernel/wiring",
		"./cmd/yanshi",
		"./internal/kernel/workqueue/pgqueue",
		"./internal/gateway/httpapi",
		"./internal/kernel/sandbox/docker",
		"./internal/platform/pg",
		"./internal/kernel/effect",
		"./internal/kernel/effect/pgeffect",
		"./internal/kernel/sandbox/k8s",
		"./sdk/nodesdk",
	}
	present := make(map[string]bool, len(order))
	for _, pkg := range pkgs {
		if slices.Contains(order, pkg) {
			present[pkg] = true
		}
	}
	if len(present) == 0 {
		return pkgs
	}
	out := make([]string, 0, len(pkgs))
	for _, pkg := range order {
		if present[pkg] {
			out = append(out, pkg)
		}
	}
	for _, pkg := range pkgs {
		if !present[pkg] {
			out = append(out, pkg)
		}
	}
	return out
}

func isPureDocOrMeta(f string) bool {
	if strings.HasSuffix(f, ".md") || f == "LICENSE" || f == ".gitignore" {
		return true
	}
	return strings.HasPrefix(f, ".agents/") || strings.HasPrefix(f, ".claude/")
}

func matchLongestPkg(f string, pkgs []pkgInfo) (pkgInfo, bool) {
	bestLen := -1
	var best pkgInfo
	for _, pkg := range pkgs {
		if pkg.Dir == "." || pkg.Dir == "" {
			if !strings.Contains(f, "/") && bestLen < 0 {
				best = pkg
				bestLen = 0
			}
			continue
		}
		if strings.HasPrefix(f, pkg.Dir+"/") && len(pkg.Dir) > bestLen {
			best = pkg
			bestLen = len(pkg.Dir)
		}
	}
	return best, bestLen >= 0
}

func markFileInPkg(f string, pkgs []pkgInfo, prodChanged, testOnlyChanged map[string]bool) bool {
	pkg, ok := matchLongestPkg(f, pkgs)
	if !ok {
		return false
	}
	rel := f
	if pkg.Dir != "." && pkg.Dir != "" {
		rel = strings.TrimPrefix(f, pkg.Dir+"/")
	}
	if strings.HasSuffix(f, "_test.go") || strings.HasPrefix(rel, "testdata/") || strings.Contains(rel, "/testdata/") {
		testOnlyChanged[pkg.ImportPath] = true
	} else {
		prodChanged[pkg.ImportPath] = true
	}
	return true
}

func toRelPkg(importPath, module string) string {
	if importPath == module {
		return "."
	}
	return "./" + strings.TrimPrefix(importPath, module+"/")
}

func printSummary(base string, files []string, p plan) {
	fmt.Printf("checkaffected: base=%s files=%d docsOnly=%v full=%v racePkgs=%d PG=%v S3=%v Docker=%v Node=%v Web=%v Buf=%v Obs=%v Sim=%v simPGOnly=%v e2eFull=%v e2eWebOnly=%v\n",
		base, len(files), p.docsOnly, p.fullCheck, len(p.racePkgs),
		p.needPG, p.needS3, p.needDocker, p.needNode, p.needWeb, p.needBufLint, p.needObservability, p.needSim, p.simPGOnly, p.e2eFull, p.e2eWebOnly)
}
