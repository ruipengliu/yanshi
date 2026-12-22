// checkaffected 根据 git diff 与 Go 包反向依赖自动选择合入 main 前所需的最小完整验证集：
//   - 纯文档或元信息变更只跑 docrefs；
//   - 未触及存储、沙箱、e2e 或 sim 时免启容器、免跑 internal/sim；
//   - 需要容器且原本未运行时，检查结束后自动执行 docker compose down（设 KEEP_DEPS=1 保留）；
//   - 触及 go.mod、go.sum、docker-compose.yml 或无法归类文件时回退为完整检查。
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
)

const defaultPGDSN = "postgres://yanshi:yanshi@127.0.0.1:54329/yanshi?sslmode=disable"
const defaultS3Addr = "127.0.0.1:58333"

const simPGRegex = "^Test(EffectsPostgresMatchesMemory|EffectsShardedMatchesMemory|PostgresMatchesMemory|ShardedPostgresMatchesMemory)$"

type pkgInfo struct {
	ImportPath   string
	Dir          string // 相对仓库根的斜杠路径，根包为 "."
	Imports      []string
	TestImports  []string
	XTestImports []string
}

type plan struct {
	docsOnly          bool
	formalNote        bool
	fullCheck         bool
	needLintGo        bool
	needBufLint       bool
	needWeb           bool
	needObservability bool
	needSim           bool
	simPGOnly         bool
	e2eFull           bool
	e2eWebOnly        bool
	needPG            bool
	needS3            bool
	needDocker        bool
	needNode          bool
	racePkgs          []string
}

func main() {
	baseFlag := flag.String("base", "", "显式指定对照的 git 提交或分支（默认 merge-base HEAD origin/main）")
	dryRun := flag.Bool("dry-run", false, "仅打印计划执行的命令与开关，不实际运行")
	flag.Parse()

	root, err := os.Getwd()
	if err != nil {
		fatalf("getwd: %v", err)
	}
	files, baseLabel, err := changedFiles(root, *baseFlag)
	if err != nil {
		fatalf("detect changes: %v", err)
	}
	module, pkgs, err := loadPackages(root)
	if err != nil {
		fatalf("load packages: %v", err)
	}
	p := buildPlan(files, pkgs, module)
	printSummary(baseLabel, files, p)
	if p.formalNote {
		fmt.Println("提示：检测到 docs/formal-verification 变更，请按 AGENTS.md 另行运行 make verify")
	}
	if err := executePlan(root, p, *dryRun); err != nil {
		fatalf("%v", err)
	}
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "checkaffected: "+format+"\n", args...)
	os.Exit(1)
}

func gitOutput(root string, args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = root
	var out, errBuf bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(errBuf.String()))
	}
	return strings.TrimSpace(out.String()), nil
}

func changedFiles(root, explicitBase string) ([]string, string, error) {
	base := explicitBase
	if base == "" {
		if mb, err := gitOutput(root, "merge-base", "HEAD", "origin/main"); err == nil && mb != "" {
			base = mb
		} else if mb, err := gitOutput(root, "merge-base", "HEAD", "main"); err == nil && mb != "" {
			base = mb
		} else {
			return nil, "", errors.New("无法确定基准提交，请用 -base 指定")
		}
	}
	diffOut, err := gitOutput(root, "diff", "--name-only", base)
	if err != nil {
		return nil, "", err
	}
	untrackedOut, err := gitOutput(root, "ls-files", "--others", "--exclude-standard")
	if err != nil {
		return nil, "", err
	}
	files := splitUniqueLines(diffOut, untrackedOut)
	if len(files) == 0 && explicitBase == "" {
		if _, err := gitOutput(root, "rev-parse", "--verify", "HEAD~1"); err == nil {
			prevOut, err := gitOutput(root, "diff", "--name-only", "HEAD~1", "HEAD")
			if err != nil {
				return nil, "", err
			}
			files = splitUniqueLines(prevOut)
			base = "HEAD~1"
		}
	}
	return files, base, nil
}

func splitUniqueLines(blocks ...string) []string {
	seen := map[string]bool{}
	var out []string
	for _, b := range blocks {
		for _, line := range strings.Split(b, "\n") {
			f := filepath.ToSlash(strings.TrimSpace(line))
			if f == "" || seen[f] {
				continue
			}
			seen[f] = true
			out = append(out, f)
		}
	}
	sort.Strings(out)
	return out
}

func loadPackages(root string) (string, []pkgInfo, error) {
	cmd := exec.Command("go", "list", "-json", "./...")
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		return "", nil, fmt.Errorf("go list -json ./...: %w", err)
	}
	var module string
	var pkgs []pkgInfo
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var raw struct {
			ImportPath   string
			Dir          string
			Imports      []string
			TestImports  []string
			XTestImports []string
			Module       *struct {
				Path string
			}
		}
		if err := dec.Decode(&raw); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return "", nil, err
		}
		if module == "" && raw.Module != nil {
			module = raw.Module.Path
		}
		rel, err := filepath.Rel(root, raw.Dir)
		if err != nil {
			return "", nil, err
		}
		pkgs = append(pkgs, pkgInfo{
			ImportPath:   raw.ImportPath,
			Dir:          filepath.ToSlash(rel),
			Imports:      raw.Imports,
			TestImports:  raw.TestImports,
			XTestImports: raw.XTestImports,
		})
	}
	if module == "" {
		return "", nil, errors.New("无法从 go list 确定 module 路径")
	}
	return module, pkgs, nil
}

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
		case f == "buf.yaml" || f == "buf.gen.yaml" || strings.HasPrefix(f, "proto/") || strings.HasPrefix(f, "gen/"):
			allNonDoc = true
			p.needLintGo = true
			p.needBufLint = true
			p.needWeb = true
			if strings.HasPrefix(f, "gen/") {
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
		case strings.HasPrefix(f, "internal/webui/"):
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
			testOnlyChanged[prefix+"internal/sandbox/docker"] = true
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
			testOnlyChanged[prefix+"internal/usage"] = true
			testOnlyChanged[prefix+"cmd/yanshi"] = true
		case strings.HasPrefix(f, "evals/"):
			allNonDoc = true
			p.needLintGo = true
			testOnlyChanged[prefix+"internal/eval"] = true
			testOnlyChanged[prefix+"cmd/yanshi-eval"] = true
		case strings.HasPrefix(f, "agents/"):
			allNonDoc = true
			p.needLintGo = true
			testOnlyChanged[prefix+"internal/agent/agentdef"] = true
			testOnlyChanged[prefix+"cmd/yanshi"] = true
			testOnlyChanged[prefix+"cmd/yanshi-eval"] = true
			testOnlyChanged[prefix+"internal/eval"] = true
		case strings.HasPrefix(f, "oneshots/"):
			allNonDoc = true
			p.needLintGo = true
			testOnlyChanged[prefix+"internal/agent/oneshot"] = true
			testOnlyChanged[prefix+"cmd/yanshi"] = true
			testOnlyChanged[prefix+"cmd/yanshi-eval"] = true
			testOnlyChanged[prefix+"internal/eval"] = true
		case strings.HasPrefix(f, "testdata/"):
			allNonDoc = true
			p.needLintGo = true
			p.e2eFull = true
			testOnlyChanged[prefix+"cmd/yanshi"] = true
			testOnlyChanged[prefix+"internal/replay"] = true
			testOnlyChanged[prefix+"internal/e2e"] = true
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

	simPkg := prefix + "internal/sim"
	e2ePkg := prefix + "internal/e2e"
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

	// 计算生产导入的反向依赖闭包；仅测试文件改动不向外扩散。
	revProd := map[string][]string{}
	for _, pkg := range pkgs {
		for _, imp := range pkg.Imports {
			if strings.HasPrefix(imp, prefix) {
				revProd[imp] = append(revProd[imp], pkg.ImportPath)
			}
		}
	}
	prodClosure := map[string]bool{}
	var queue []string
	for pkg := range prodChanged {
		if !prodClosure[pkg] {
			prodClosure[pkg] = true
			queue = append(queue, pkg)
		}
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, dependent := range revProd[cur] {
			if !prodClosure[dependent] {
				prodClosure[dependent] = true
				queue = append(queue, dependent)
			}
		}
	}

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
		return name == prefix+"internal/pg" ||
			strings.HasPrefix(name, prefix+"internal/pg/") ||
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
		return name == prefix+"internal/pg" ||
			strings.HasPrefix(name, prefix+"internal/pg/") ||
			strings.Contains(name, "/pg") ||
			name == prefix+"internal/shard" ||
			name == prefix+"internal/app" ||
			name == prefix+"internal/deploytest"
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
	if p.e2eFull || active[prefix+"internal/artifact/s3blob"] || active[prefix+"internal/artifact"] || active[prefix+"internal/app"] {
		p.needS3 = true
	}
	if p.e2eFull || active[prefix+"internal/sandbox"] || active[prefix+"internal/sandbox/docker"] {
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

// prioritizeLongPkgs 按最长耗时优先（LPT）将耗时最长的包前置，避免后半程单包独跑导致其余 CPU 核心闲置。
func prioritizeLongPkgs(pkgs []string) []string {
	order := []string{"./internal/e2e", "./internal/app", "./cmd/yanshi", "./internal/workqueue/pgqueue", "./internal/httpapi", "./internal/sandbox/docker", "./internal/pg", "./internal/eval", "./internal/effect", "./internal/effect/pgeffect", "./internal/sandbox/k8s", "./sdk/nodesdk"}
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

func executePlan(root string, p plan, dryRun bool) error {
	run := func(env []string, name string, args ...string) error {
		fmt.Printf("→ %s %s\n", name, strings.Join(args, " "))
		if dryRun {
			return nil
		}
		cmd := exec.Command(name, args...)
		cmd.Dir = root
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if len(env) > 0 {
			cmd.Env = append(os.Environ(), env...)
		}
		return cmd.Run()
	}

	if p.docsOnly {
		return run(nil, "go", "run", "./scripts/docrefs")
	}
	if p.needLintGo {
		if err := run(nil, "make", "lint-go"); err != nil {
			return err
		}
	}
	if p.needBufLint {
		gopathBytes, err := exec.Command("go", "env", "GOPATH").Output()
		if err != nil {
			return err
		}
		gobin := filepath.Join(strings.TrimSpace(string(gopathBytes)), "bin")
		if err := run([]string{"PATH=" + gobin + string(os.PathListSeparator) + os.Getenv("PATH")}, "buf", "lint"); err != nil {
			return err
		}
	}
	if p.needWeb {
		if err := run(nil, "make", "web"); err != nil {
			return err
		}
		if err := run(nil, "sh", "-c", "cd sdk/web && pnpm lint"); err != nil {
			return err
		}
	}
	if p.needObservability {
		if err := run(nil, "make", "check-observability"); err != nil {
			return err
		}
	}

	if p.needPG || p.needS3 || p.needDocker {
		wasRunning := false
		if !dryRun {
			out, err := exec.Command("docker", "compose", "ps", "--status", "running", "-q").Output()
			wasRunning = err == nil && strings.TrimSpace(string(out)) != ""
		}
		if !wasRunning && os.Getenv("KEEP_DEPS") != "1" {
			defer func() {
				fmt.Println("→ docker compose down")
				if dryRun {
					return
				}
				cmd := exec.Command("docker", "compose", "down")
				cmd.Dir = root
				cmd.Stdout = os.Stdout
				cmd.Stderr = os.Stderr
				_ = cmd.Run()
			}()
		}
		if err := run(nil, "docker", "compose", "up", "-d", "--wait"); err != nil {
			return err
		}
		if p.needDocker {
			if err := run(nil, "sh", "-c", "docker image inspect python:3.12-slim >/dev/null 2>&1 || docker pull -q python:3.12-slim"); err != nil {
				return err
			}
		}
	}

	testEnv := []string{
		"YANSHI_TEST_PG=" + boolValue(p.needPG, defaultPGDSN),
		"YANSHI_TEST_S3=" + boolValue(p.needS3, defaultS3Addr),
		"YANSHI_TEST_DOCKER=" + boolValue(p.needDocker, "1"),
		"YANSHI_TEST_NODE=" + boolValue(p.needNode, "1"),
	}
	overlapSim := p.needSim && !p.simPGOnly && len(p.racePkgs) >= 4 && !dryRun
	var simBuf bytes.Buffer
	var simCmd *exec.Cmd
	if overlapSim {
		fmt.Printf("→ GOMAXPROCS=2 GOGC=400 go test -skip %s ./internal/sim (parallel with race)\n", simPGRegex)
		simCmd = exec.Command("go", "test", "-skip", simPGRegex, "./internal/sim")
		simCmd.Dir = root
		simCmd.Env = append(os.Environ(), "YANSHI_TEST_PG=", "GOMAXPROCS=2", "GOGC=400")
		simCmd.Stdout = &simBuf
		simCmd.Stderr = &simBuf
		if err := simCmd.Start(); err != nil {
			return err
		}
	}
	var raceErr error
	if len(p.racePkgs) > 0 {
		args := append([]string{"test", "-p", "6", "-race"}, p.racePkgs...)
		raceErr = run(testEnv, "go", args...)
	}
	if overlapSim {
		simErr := simCmd.Wait()
		_, _ = os.Stdout.Write(simBuf.Bytes())
		if err := errors.Join(raceErr, simErr); err != nil {
			return err
		}
	} else if raceErr != nil {
		return raceErr
	}
	if p.e2eWebOnly && !p.e2eFull {
		webEnv := []string{
			"YANSHI_TEST_PG=",
			"YANSHI_TEST_S3=",
			"YANSHI_TEST_DOCKER=",
			"YANSHI_TEST_NODE=1",
		}
		if err := run(webEnv, "go", "test", "-race", "./internal/e2e", "-run", "^Test(WebSDK|Console)"); err != nil {
			return err
		}
	}
	if p.needSim {
		simEnv := append([]string{"GOGC=400"}, testEnv...)
		if p.simPGOnly {
			if err := run(simEnv, "go", "test", "-parallel", "28", "./internal/sim", "-run", simPGRegex); err != nil {
				return err
			}
		} else if overlapSim {
			if err := run(simEnv, "go", "test", "-parallel", "16", "./internal/sim", "-run", simPGRegex); err != nil {
				return err
			}
			if err := run(testEnv, "go", "test", "-race", "./internal/sim", "-run", "^Test(Simulation|ExternalLoop)IsDeterministic$"); err != nil {
				return err
			}
		} else {
			if err := run(simEnv, "go", "test", "-parallel", "28", "./internal/sim"); err != nil {
				return err
			}
			if err := run(testEnv, "go", "test", "-race", "./internal/sim", "-run", "^Test(Simulation|ExternalLoop)IsDeterministic$"); err != nil {
				return err
			}
		}
	}
	return nil
}

func boolValue(ok bool, v string) string {
	if ok {
		return v
	}
	return ""
}
