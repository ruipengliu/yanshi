// archlint 检查 Go 包的五层单向依赖边界：
//
//	internal/platform (0) ← internal/kernel (1) ← internal/gateway (2) ← internal/extensions (3) ← internal/testkit (4)
//
// 另强制：
//   - internal/ 与 cmd/ 非测试代码的操作日志只使用受控错误码（不含 testkit）；
//   - internal/ 顶层只允许上述 5 个目录；
//   - internal/platform 与 internal/kernel 的测试文件同样禁止反向导入 gateway/extensions/testkit；
//   - 公开 api 模块只能导入自身，公开 sdk 模块禁止导入 internal 或 cmd。
package main

import (
	"flag"
	"fmt"
	"go/ast"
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
	printMetrics := flag.Bool("print-metrics", false, "打印当前接口面积与代码规模实测值")
	flag.Parse()
	if *printMetrics {
		m, err := measureSurface(".")
		if err != nil {
			fmt.Fprintln(os.Stderr, "archlint:", err)
			os.Exit(2)
		}
		fmt.Printf("http_routes=%d event_oneof=%d spi_exported=%d sdk_go_exported=%d yaml_keys=%d kernel_loc=%d core_loc=%d\n",
			m.HTTPRoutes, m.EventOneofVariants, m.SPIExportedSymbols, m.SDKGoExportedSymbols, m.YAMLConfigKeys, m.KernelNonTestLOC, m.CoreNonTestLOC)
		return
	}
	violations, err := checkArchitecture(".")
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

func checkArchitecture(root string) ([]string, error) {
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
		mode := parser.SkipObjectResolution
		if isTest {
			mode |= parser.ImportsOnly
		}
		file, err := parser.ParseFile(fset, filename, nil, mode)
		if err != nil {
			return err
		}
		if !isTest {
			if (inTree(source, "internal") && !inTree(source, "internal/testkit")) || inTree(source, "cmd", "server", "api", "spi") {
				checkLogFields(file, rootModule, func(key ast.Expr, reason string) {
					line := fset.PositionFor(key.Pos(), false).Line
					violations = append(violations, fmt.Sprintf("%s:%d: %s", rel, line, reason))
				})
			}
			checkOwnership(source, file, func(id *ast.Ident, reason string) {
				line := fset.PositionFor(id.Pos(), false).Line
				violations = append(violations, fmt.Sprintf("%s:%d: %s %s", rel, line, id.Name, reason))
			})
			if inTree(source, pureCore) {
				checkCoreProductLiterals(file, func(n ast.Node, reason string) {
					line := fset.PositionFor(n.Pos(), false).Line
					violations = append(violations, fmt.Sprintf("%s:%d: %s", rel, line, reason))
				})
			}
		}
		for _, spec := range file.Imports {
			line := fset.PositionFor(spec.Path.Pos(), false).Line
			importPath, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return fmt.Errorf("%s:%d: 无法解析导入路径 %s: %w", rel, line, spec.Path.Value, err)
			}
			target, ok := resolveRepoTarget(mods, importPath)
			if !ok {
				if inTree(source, "spi") && !isTest && strings.Contains(strings.Split(importPath, "/")[0], ".") {
					violations = append(violations, fmt.Sprintf("%s:%d: 公开契约包 spi 仅允许依赖标准库与 api（%s/%s 导入 %s）", rel, line, rootModule, source, importPath))
				}
				if !isTest && (source == wiring || source == "server") && strings.HasPrefix(importPath, "github.com/jackc/pgx") {
					violations = append(violations, fmt.Sprintf("%s:%d: 核心装配包不得直接依赖 pgx/PostgreSQL 驱动（%s/%s 导入 %s）", rel, line, rootModule, source, importPath))
				}
				if !isTest && inTree(source, "internal/gateway") && strings.HasPrefix(importPath, "github.com/jackc/pgx") {
					violations = append(violations, fmt.Sprintf("%s:%d: 网关不得直接依赖 pgx/PostgreSQL 驱动（%s/%s 导入 %s）", rel, line, rootModule, source, importPath))
				}
				if inTree(source, pureCore) && !isTest {
					if reason := forbiddenCoreExternalImport(importPath); reason != "" {
						violations = append(violations, fmt.Sprintf("%s:%d: %s（%s/%s 导入 %s）", rel, line, reason, rootModule, source, importPath))
					}
				}
				if source == "spi/memstore" && !isTest {
					switch importPath {
					case "os", "syscall", "path/filepath", "hash/crc32":
						violations = append(violations, fmt.Sprintf("%s:%d: 纯内存参考引擎 spi/memstore 不得依赖磁盘或系统调用（请将持久化代码置于 spi/memstore/filestore，%s/%s 导入 %s）", rel, line, rootModule, source, importPath))
					}
				}
				continue
			}
			if reason := forbiddenImport(source, target, isTest); reason != "" {
				violations = append(violations, fmt.Sprintf("%s:%d: %s（%s/%s 导入 %s）", rel, line, reason, rootModule, source, importPath))
			}
		}
		return nil
	})
	if err != nil {
		return violations, err
	}
	budgetViolations, err := checkBudget(root)
	if err != nil {
		return violations, err
	}
	violations = append(violations, budgetViolations...)
	return violations, nil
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

func hasPGSegment(target string) bool {
	for seg := range strings.SplitSeq(target, "/") {
		if strings.HasPrefix(seg, "pg") || seg == "postgres" {
			return true
		}
	}
	return false
}

func forbiddenImport(source, target string, isTest bool) string {
	if inTree(source, pureCore) && !isTest && !inTree(target, pureCore, "api") {
		return "纯核心包 internal/kernel/core 仅允许导入标准库与 api（严禁依赖存储、平台或上层内核）"
	}
	if inTree(source, "api") && !inTree(target, "api") {
		return "公开契约模块 api 不得导入仓库内其他包"
	}
	if inTree(source, "spi") && !inTree(target, "spi", "api") {
		return "公开契约包 spi 仅允许导入 spi 或 api"
	}
	if inTree(source, "sdk") && inTree(target, "internal", "cmd", "server") {
		return "公开 SDK 不得导入 internal、cmd 或 server"
	}
	if inTree(source, "server") && inTree(target, "cmd") {
		return "装配层 server 不得导入 cmd"
	}
	if inTree(source, "server") && !inTree(target, "internal/testkit/conformance") && inTree(target, "internal/testkit") {
		return "装配层 server 不得导入 testkit"
	}
	if source == "server" && !isTest && (inTree(target, "internal/platform/pg") ||
		inTree(target, "internal/kernel/wiring/pgwiring") ||
		(inTree(target, "internal/kernel") && hasPGSegment(target))) {
		return "装配层 server 主包不得直接依赖 PostgreSQL 实现（PG 驱动应隔离在 server/builtins）"
	}
	if inTree(source, "server/builtins") && !isTest && inTree(target, "internal/gateway") {
		return "内置策略实现 server/builtins 不得反向依赖网关层 internal/gateway"
	}
	if source == "server" && !isTest && inTree(target,
		"internal/kernel/artifact/fsblob",
	) {
		return "装配层 server 主包不得直接依赖具体基础设施实现（应隔离在 server/builtins 并经 Registry 注册）"
	}
	if source == wiring && !isTest && (inTree(target, "internal/platform/pg") ||
		(inTree(target, "internal/kernel") && hasPGSegment(target))) {
		return "内核装配包 wiring 不得直接依赖 PostgreSQL 实现（PG 装配应隔离在 wiring/pgwiring）"
	}
	if inTree(source, "cmd") && !inTree(target, "internal/testkit/conformance") && inTree(target, "internal/testkit") {
		return "生产命令 cmd 不得导入 testkit"
	}

	srcLayer, srcRank, srcInternal := internalLayerOf(source)
	tgtLayer, tgtRank, tgtInternal := internalLayerOf(target)
	if srcInternal {
		if inTree(target, "server", "cmd") {
			return fmt.Sprintf("L%d (%s) 不得反向导入上层", srcRank, srcLayer)
		}
		if srcRank <= 1 && inTree(target, "internal/gateway", "internal/extensions", "internal/testkit") {
			return fmt.Sprintf("L%d (%s) 不得反向导入上层", srcRank, srcLayer)
		}
		if isTest {
			return ""
		}
		if tgtInternal && tgtRank > srcRank {
			return fmt.Sprintf("违反五层单向依赖：%s (L%d) 不得导入 %s (L%d)", srcLayer, srcRank, tgtLayer, tgtRank)
		}
		if inTree(source, "internal/kernel/session") && inTree(target, "internal/kernel/effect") {
			return "会话投影不得依赖效果账本"
		}
		if inTree(source,
			"internal/kernel/core",
			"internal/kernel/session",
			"internal/kernel/effect",
			"internal/kernel/policy",
			"internal/kernel/eventlog",
			"internal/kernel/workqueue",
			"internal/kernel/service",
			"internal/kernel/runtime",
		) && !hasPGSegment(source) && inTree(target,
			"internal/kernel/node",
			"internal/kernel/outbox",
			"internal/kernel/janitor",
		) {
			return "核心内核包不得反向依赖可选能力模块（node/outbox/janitor）"
		}
		if inTree(source, "internal/kernel/service") && (inTree(target, "internal/platform/pg") ||
			(inTree(target, "internal/kernel") && hasPGSegment(target))) {
			return "应用服务不得依赖 PostgreSQL 实现"
		}
		if inTree(source, "internal/kernel/runtime") && (inTree(target, "internal/platform/pg") ||
			(inTree(target, "internal/kernel") && hasPGSegment(target))) {
			return "执行调度（runtime）不得依赖 PostgreSQL 实现"
		}
		if inTree(source, "internal/kernel/policy") && inTree(target,
			"internal/kernel/session", "internal/kernel/service", "internal/kernel/runtime", "internal/kernel/delegation", wiring, authority) {
			return "L0 披露裁决（policy）不得依赖上层内核包"
		}
		if inTree(source, authority) && inTree(target, wiring, "internal/kernel/runtime") {
			return "效果策略（authority）不得依赖装配层或执行调度"
		}
		if srcLayer == "extensions" && !inTree(source, "internal/extensions/cli") &&
			inTree(target, wiring, "internal/kernel/runtime", "internal/kernel/node", "internal/kernel/workqueue") {
			return "扩展适配器不得依赖内核装配或执行设施"
		}
		if srcLayer == "gateway" && (source != "internal/gateway" || target != wiring) &&
			inTree(target, wiring, "internal/kernel/runtime", "internal/kernel/effect/pgeffect") {
			return "网关不得依赖内核装配、执行或效果存储实现"
		}
		if srcLayer == "gateway" && (inTree(target, "internal/platform/pg") || (inTree(target, "internal/kernel") && hasPGSegment(target))) {
			return "网关不得依赖 PostgreSQL 实现"
		}
	}
	return ""
}

const (
	authority = "internal/kernel/authority"
	wiring    = "internal/kernel/wiring"
	pureCore  = "internal/kernel/core"
)

func forbiddenCoreExternalImport(importPath string) string {
	switch importPath {
	case "context", "os", "os/exec", "os/signal", "net", "net/http", "database/sql", "log", "log/slog", "io/fs", "path/filepath":
		return "纯核心包 internal/kernel/core 禁止导入 IO、网络、日志或 context 包"
	}
	if strings.Contains(strings.Split(importPath, "/")[0], ".") &&
		!strings.HasPrefix(importPath, "google.golang.org/protobuf") &&
		importPath != "github.com/tidwall/btree" {
		return "纯核心包 internal/kernel/core 仅允许标准库、api 与纯内存数据结构"
	}
	return ""
}

// checkCoreProductLiterals 禁止纯核心包中的非测试代码硬编码上层产品命名（MCP、沙箱、委派节点等）。
func checkCoreProductLiterals(file *ast.File, report func(ast.Node, string)) {
	forbiddenSubstrings := []string{"mcp_", "sbx_", "@agent"}
	ast.Inspect(file, func(n ast.Node) bool {
		if _, isImport := n.(*ast.ImportSpec); isImport {
			return false
		}
		lit, ok := n.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return true
		}
		val, err := strconv.Unquote(lit.Value)
		if err != nil {
			return true
		}
		lower := strings.ToLower(val)
		for _, sub := range forbiddenSubstrings {
			if strings.Contains(lower, sub) {
				report(lit, fmt.Sprintf("纯核心包 internal/kernel/core 禁止硬编码产品前缀字面量 %q", sub))
				return true
			}
		}
		if lower == "sandbox" {
			report(lit, `纯核心包 internal/kernel/core 禁止硬编码产品字面量 "sandbox"`)
		}
		return true
	})
}

// 只检查写入和调用，字段声明、读取以及注释中的同名文本不参与裁决。
func checkOwnership(source string, file *ast.File, report func(*ast.Ident, string)) {
	ownsPolicy := source == authority || source == wiring
	checkWrite := func(id *ast.Ident) {
		switch id.Name {
		case "ResolveEffect":
			if !ownsPolicy {
				report(id, "只能由 authority 或 wiring 设置")
			}
		case "EffectAdapters", "EffectAdapterFactories":
			if id.Name == "EffectAdapters" && inTree(source, "internal/testkit") {
				return
			}
			if source != wiring && source != "cmd/yanshi" && !inTree(source, "server") {
				report(id, "只能由装配入口设置")
			}
		}
	}
	ast.Inspect(file, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.AssignStmt:
			for _, lhs := range x.Lhs {
				expr := ast.Unparen(lhs)
				// 写入适配器映射的单个条目也属于注册。
				if index, ok := expr.(*ast.IndexExpr); ok {
					expr = ast.Unparen(index.X)
				}
				if sel, ok := expr.(*ast.SelectorExpr); ok {
					checkWrite(sel.Sel)
				}
			}
		case *ast.KeyValueExpr:
			if key, ok := x.Key.(*ast.Ident); ok {
				checkWrite(key)
			}
		case *ast.CallExpr:
			if sel, ok := ast.Unparen(x.Fun).(*ast.SelectorExpr); ok && sel.Sel.Name == "ApprovalSummary" && inTree(source, authority, wiring) {
				report(sel.Sel, "审批策略不得通过调用摘要推断")
			}
		}
		return true
	})
}
