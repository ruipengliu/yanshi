// archlint 检查 Go 包的五层单向依赖边界（ADR-0073、ADR-0080）：
//
//	internal/platform (0) ← internal/kernel (1) ← internal/gateway (2) ← internal/extensions (3) ← internal/testkit (4)
//
// 另强制：
//   - internal/ 顶层只允许上述 5 个目录；
//   - internal/platform 与 internal/kernel 的测试文件同样禁止反向导入 gateway/extensions/testkit/examples；
//   - 公开 api 模块只能导入自身，公开 sdk 模块禁止导入 internal，examples 只能导入公开 api/sdk。
package main

import (
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
)

var internalLayers = map[string]int{
	"platform":   0,
	"kernel":     1,
	"gateway":    2,
	"extensions": 3,
	"testkit":    4,
}

func main() {
	violations, err := checkImports(".")
	if err != nil {
		fmt.Fprintln(os.Stderr, "archlint:", err)
		os.Exit(2)
	}
	for _, violation := range violations {
		fmt.Println(violation)
	}
	if len(violations) > 0 {
		os.Exit(1)
	}
}

type modEntry struct {
	prefix string
	dir    string
}

func discoverModules(root string) ([]modEntry, error) {
	var mods []modEntry
	err := filepath.WalkDir(root, func(filename string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			switch entry.Name() {
			case "node_modules", ".git", ".agents", ".claude", "testdata", "build", "bin":
				return filepath.SkipDir
			}
			return nil
		}
		if entry.Name() != "go.mod" {
			return nil
		}
		modPath, err := readModule(filename)
		if err != nil {
			return err
		}
		relDir, err := filepath.Rel(root, filepath.Dir(filename))
		if err != nil {
			return err
		}
		relDir = filepath.ToSlash(relDir)
		if relDir == "." {
			relDir = ""
		}
		mods = append(mods, modEntry{prefix: modPath, dir: relDir})
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(mods) == 0 {
		return nil, fmt.Errorf("%s: 未找到 go.mod", root)
	}
	for i := 0; i < len(mods); i++ {
		for j := i + 1; j < len(mods); j++ {
			if len(mods[j].prefix) > len(mods[i].prefix) {
				mods[i], mods[j] = mods[j], mods[i]
			}
		}
	}
	return mods, nil
}

func resolveRepoTarget(mods []modEntry, importPath string) (string, bool) {
	for _, m := range mods {
		if importPath == m.prefix {
			return m.dir, true
		}
		if rest, ok := strings.CutPrefix(importPath, m.prefix+"/"); ok {
			if m.dir == "" {
				return rest, true
			}
			return m.dir + "/" + rest, true
		}
	}
	return "", false
}

func internalLayerOf(p string) (name string, rank int, ok bool) {
	rest, isInternal := strings.CutPrefix(p, "internal/")
	if !isInternal {
		return "", -1, false
	}
	top, _, _ := strings.Cut(rest, "/")
	r, known := internalLayers[top]
	return top, r, known
}

func checkImports(root string) ([]string, error) {
	mods, err := discoverModules(root)
	if err != nil {
		return nil, err
	}
	rootModule := mods[len(mods)-1].prefix
	for _, m := range mods {
		if m.dir == "" {
			rootModule = m.prefix
			break
		}
	}

	var violations []string
	fset := token.NewFileSet()
	err = filepath.WalkDir(root, func(filename string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(root, filename)
		if err != nil {
			return err
		}
		rel := filepath.ToSlash(relative)
		if entry.IsDir() {
			if path.Dir(rel) == "internal" {
				if _, known := internalLayers[entry.Name()]; !known {
					violations = append(violations, fmt.Sprintf("%s: 非法的 internal 顶层目录（只允许 platform/kernel/gateway/extensions/testkit）", rel))
					return filepath.SkipDir
				}
			}
			switch path.Base(rel) {
			case "node_modules", ".git", ".agents", ".claude", "testdata":
				return filepath.SkipDir
			}
			switch rel {
			case "gen", "build", "bin":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(filename, ".go") {
			return nil
		}
		source := path.Dir(rel)
		isTest := strings.HasSuffix(filename, "_test.go")
		file, err := parser.ParseFile(fset, filename, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, spec := range file.Imports {
			line := fset.PositionFor(spec.Path.Pos(), false).Line
			importPath, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return fmt.Errorf("%s:%d: 无法解析导入路径 %s: %w", rel, line, spec.Path.Value, err)
			}
			target, ok := resolveRepoTarget(mods, importPath)
			if !ok {
				continue
			}
			if reason := forbiddenImport(source, target, isTest); reason != "" {
				violations = append(violations, fmt.Sprintf("%s:%d: %s（%s/%s 导入 %s）", rel, line, reason, rootModule, source, importPath))
			}
		}
		return nil
	})
	return violations, err
}

func readModule(p string) (string, error) {
	data, err := os.ReadFile(p)
	if err != nil {
		return "", err
	}
	for line := range strings.Lines(string(data)) {
		directive, _, _ := strings.Cut(line, "//")
		fields := strings.Fields(directive)
		if len(fields) == 0 || fields[0] != "module" {
			continue
		}
		if len(fields) != 2 {
			return "", fmt.Errorf("%s: 无效的 module 声明", p)
		}
		module := fields[1]
		if strings.HasPrefix(module, `"`) {
			module, err = strconv.Unquote(module)
			if err != nil || module == "" {
				return "", fmt.Errorf("%s: 无效的模块路径 %s", p, fields[1])
			}
		}
		return module, nil
	}
	return "", fmt.Errorf("%s: 缺少 module 声明", p)
}

func inTree(p string, roots ...string) bool {
	for _, root := range roots {
		if p == root || strings.HasPrefix(p, root+"/") {
			return true
		}
	}
	return false
}

func forbiddenImport(source, target string, isTest bool) string {
	if inTree(source, "api") && !inTree(target, "api") {
		return "公开契约模块 api 不得导入仓库内其他包"
	}
	if inTree(source, "sdk") && inTree(target, "internal", "cmd", "examples") {
		return "公开 SDK 不得导入 internal、cmd 或 examples"
	}
	if inTree(source, "examples") && inTree(target, "internal", "cmd") {
		return "示例模块 examples 只能导入公开 api 与 sdk，不得导入内核内部包"
	}
	if inTree(source, "cmd") && !inTree(target, "internal/testkit/conformance") && inTree(target, "internal/testkit", "examples") {
		return "生产命令 cmd 不得导入 testkit 或 examples"
	}

	srcLayer, srcRank, srcInternal := internalLayerOf(source)
	tgtLayer, tgtRank, tgtInternal := internalLayerOf(target)
	if srcInternal {
		if srcRank <= 1 && inTree(target, "internal/gateway", "internal/extensions", "internal/testkit", "examples") {
			return fmt.Sprintf("L%d (%s) 不得反向导入上层或示例", srcRank, srcLayer)
		}
		if isTest {
			return ""
		}
		if inTree(target, "examples") {
			return "内部包不得导入 examples"
		}
		if tgtInternal && tgtRank > srcRank {
			return fmt.Sprintf("违反五层单向依赖：%s (L%d) 不得导入 %s (L%d)", srcLayer, srcRank, tgtLayer, tgtRank)
		}
		if inTree(source, "internal/kernel/policy") && inTree(target,
			"internal/kernel/session", "internal/kernel/service", "internal/kernel/runtime", "internal/kernel/delegation", "internal/kernel/wiring") {
			return "L0 披露裁决（policy）不得依赖上层内核包"
		}
	}
	return ""
}
