// checkaffected 根据 git diff 与 Go 包反向依赖自动选择合入 main 前所需的最小完整验证集：
//   - 纯文档或元信息变更只跑 docrefs；
//   - 未触及存储、e2e 或 sim 时免启容器、免跑 internal/testkit/sim；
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
	"sort"
	"strings"
)

const (
	defaultPGDSN = "postgres://yanshi:yanshi@127.0.0.1:54329/yanshi?sslmode=disable" //nolint:gosec // G101: local docker-compose dev database DSN
	simPGRegex   = "^Test(EffectsPostgresMatchesMemory|PostgresMatchesMemory)$"
	simDetRegex  = "^Test(Simulation|EffectsSimulation|ScheduleSimulation|ArchiveSimulation|GatewaySimulation)IsDeterministic$"
)

type pkgInfo struct {
	ImportPath   string
	Dir          string // 相对仓库根的斜杠路径，根包为 "."
	Imports      []string
	TestImports  []string
	XTestImports []string
}

type plan struct {
	docsOnly         bool
	fullCheck        bool
	needLintGo       bool
	needBufLint      bool
	needCheckModules bool
	needSpecs        bool
	needWeb          bool
	needPython       bool
	needSim          bool
	simPGOnly        bool
	e2eFull          bool
	e2eWebOnly       bool
	e2ePythonOnly    bool
	needPG           bool
	needNode         bool
	racePkgs         []string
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
	if err := executePlan(root, p, *dryRun); err != nil {
		fatalf("%v", err)
	}
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "checkaffected: "+format+"\n", args...)
	os.Exit(1)
}

func gitOutput(root string, args ...string) (string, error) {
	cmd := exec.Command("git", args...) //nolint:gosec // G204: fixed git command with arg slice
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
	// 工作区包含根模块与 api / sdk/go 子模块，须一并展开，否则修改 api/** 或 sdk/go/** 无法触发反向依赖回归。
	cmd := exec.Command("go", "list", "-json", "./...", "./api/...", "./sdk/go/...")
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		return "", nil, fmt.Errorf("go list -json ./... ./api/... ./sdk/go/...: %w", err)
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
				Dir  string
			}
		}
		if err := dec.Decode(&raw); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return "", nil, err
		}
		if raw.Module != nil {
			if modRel, relErr := filepath.Rel(root, raw.Module.Dir); relErr == nil && filepath.ToSlash(modRel) == "." {
				module = raw.Module.Path
			} else if module == "" {
				module = raw.Module.Path
			}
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
