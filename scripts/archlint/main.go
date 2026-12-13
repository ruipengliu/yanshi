// archlint 检查 Go 包的分层依赖边界，依赖方向见 ADR-0072、ADR-0073。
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

func checkImports(root string) ([]string, error) {
	module, err := readModule(filepath.Join(root, "go.mod"))
	if err != nil {
		return nil, err
	}

	var violations []string
	fset := token.NewFileSet()
	err = filepath.WalkDir(root, func(filename string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() && (!strings.HasSuffix(filename, ".go")) {
			return nil
		}
		relative, err := filepath.Rel(root, filename)
		if err != nil {
			return err
		}
		rel := filepath.ToSlash(relative)
		if entry.IsDir() {
			if rel == "internal/l1" {
				violations = append(violations, "internal/l1 已移除，使用 internal/agent")
				return filepath.SkipDir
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
		source := path.Dir(rel)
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
			target, ok := strings.CutPrefix(importPath, module+"/")
			if !ok {
				continue
			}
			if inTree(target, "internal/l1") {
				violations = append(violations, fmt.Sprintf("%s:%d: 禁止导入已移除的 internal/l1（%s）", rel, line, importPath))
				continue
			}
			// 测试仍允许跨层装配，只禁止已经退役的物理路径。
			if strings.HasSuffix(filename, "_test.go") {
				continue
			}
			if reason := forbiddenImport(source, target); reason != "" {
				violations = append(violations, fmt.Sprintf("%s:%d: %s（%s/%s 导入 %s）", rel, line, reason, module, source, importPath))
			}
		}
		return nil
	})
	return violations, err
}

func readModule(path string) (string, error) {
	data, err := os.ReadFile(path)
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
			return "", fmt.Errorf("%s: 无效的 module 声明", path)
		}
		module := fields[1]
		if strings.HasPrefix(module, `"`) {
			module, err = strconv.Unquote(module)
			if err != nil || module == "" {
				return "", fmt.Errorf("%s: 无效的模块路径 %s", path, fields[1])
			}
		}
		return module, nil
	}
	return "", fmt.Errorf("%s: 缺少 module 声明", path)
}

func inTree(path string, roots ...string) bool {
	for _, root := range roots {
		if path == root || strings.HasPrefix(path, root+"/") {
			return true
		}
	}
	return false
}

func isL1(path string) bool {
	return inTree(path, "internal/agent", "sdk/go/orchestrator")
}

func forbiddenImport(source, target string) string {
	internal := inTree(source, "internal")
	// L2 隔离也适用于装配包，重叠的规则只报告一次。
	if inTree(target, "examples/l2") && (internal || inTree(source, "cmd/yanshi", "sdk")) {
		return "生产包不得导入 L2 示例"
	}
	if inTree(source, "internal/service", "internal/runtime", "internal/call", "internal/capability", "internal/delegation", "internal/modelgw") &&
		inTree(target, "internal/agentdef", "internal/release", "internal/oneshot", "internal/agent/agentdef", "internal/agent/release", "internal/agent/oneshot") {
		return "L0 只经契约读取固定版本与准入上界"
	}
	if inTree(target, "internal/eval", "internal/model/codex", "internal/decision/offline") &&
		!inTree(source, "cmd/yanshi-eval", "internal/eval", "internal/model/codex", "internal/decision/offline") {
		return "生产包不得导入离线评测或 Judge"
	}
	switch {
	case inTree(source, "internal/policy"):
		if inTree(target, "internal/session", "internal/service", "internal/runtime", "internal/delegation",
			"internal/memory", "internal/agent", "internal/adapter") {
			return "L0 披露裁决不得依赖上层包"
		}
	case isL1(source):
		if inTree(target, "internal/app", "internal/memory/pgmemory") ||
			inTree(source, "internal/agent/memory") && inTree(target, "internal/service", "internal/runtime", "internal/httpapi") {
			return "L1 记忆策略须经内核记忆接口访问运行时与存储"
		}
		if inTree(source, "internal/agent/oneshot") && inTree(target, "internal/auth") {
			return "L1 单次调用不得构造入口身份"
		}
		if inTree(source, "internal/agent/card", "internal/agent/askuser") &&
			inTree(target, "internal/service", "internal/feed", "internal/runtime", "internal/httpapi", "internal/channel", "internal/auth") {
			return "L1 交互策略不得依赖入口身份、提交或投影实现"
		}
		if inTree(source, "internal/agent/callorch", "internal/agent/callhistory", "internal/agent/readaloud", "internal/agent/capture") && inTree(target, "internal/service") {
			return "L1 渲染与通话策略不得导入 L0 服务"
		}
		if inTree(target, "internal/modelgw") {
			return "L1 不得导入模型流网关实现"
		}
		if inTree(target, "internal/adapter") {
			return "L1 不得导入能力适配器"
		}
		if inTree(target, "internal/pg", "internal/eventlog", "internal/workqueue", "internal/effect",
			"internal/lifecycle", "internal/janitor", "internal/shard", "internal/session", "internal/inputindex", "internal/interaction", "internal/summary", "internal/revocation", "internal/policy") {
			return "L1 不得导入 L0 底层存储与裁决包"
		}
	case inTree(source, "internal/adapter", "sdk/nodesdk", "sdk/mobile"):
		if isL1(target) {
			return "能力适配器不得导入 L1"
		}
		if inTree(target, "internal/pg", "internal/eventlog", "internal/workqueue", "internal/lifecycle",
			"internal/janitor", "internal/shard", "internal/session", "internal/inputindex", "internal/interaction", "internal/summary", "internal/revocation", "internal/policy") {
			return "能力适配器不得导入 L0 存储与裁决包"
		}
	case internal && !inTree(source, "internal/app", "internal/e2e", "internal/sim", "internal/eval", "internal/deploytest"):
		if isL1(target) {
			return "L0 核心不得导入 L1"
		}
		if inTree(target, "internal/adapter") {
			return "L0 核心不得导入能力适配器"
		}
	}
	return ""
}
