package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"strings"
)

// SurfaceBudget 定义仓库接口面积与代码规模上限（棘轮门禁：只减不增，新增须在 PR 中附 vision §4.1 理由或等价删减）。
type SurfaceBudget struct {
	MaxHTTPRoutes           int `json:"max_http_routes"`
	MaxEventOneofVariants   int `json:"max_event_oneof_variants"`
	MaxSPIExportedSymbols   int `json:"max_spi_exported_symbols"`
	MaxSDKGoExportedSymbols int `json:"max_sdk_go_exported_symbols"`
	MaxYAMLConfigKeys       int `json:"max_yaml_config_keys"`
	MaxKernelNonTestLOC     int `json:"max_kernel_non_test_loc"`
	MaxCoreNonTestLOC       int `json:"max_core_non_test_loc"`
}

// SurfaceMetrics 记录当前仓库实测的接口面积与代码规模。
type SurfaceMetrics struct {
	HTTPRoutes           int
	EventOneofVariants   int
	SPIExportedSymbols   int
	SDKGoExportedSymbols int
	YAMLConfigKeys       int
	KernelNonTestLOC     int
	CoreNonTestLOC       int
}

const budgetRelPath = "scripts/archlint/budget.json"

func checkBudget(root string) ([]string, error) {
	budgetPath := filepath.Join(root, filepath.FromSlash(budgetRelPath))
	raw, err := os.ReadFile(budgetPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("读取面积预算文件 %s 失败: %w", budgetRelPath, err)
	}
	var budget SurfaceBudget
	if err := json.Unmarshal(raw, &budget); err != nil {
		return nil, fmt.Errorf("解析面积预算文件 %s 失败: %w", budgetRelPath, err)
	}
	metrics, err := measureSurface(root)
	if err != nil {
		return nil, err
	}
	return compareBudget(metrics, budget), nil
}

func compareBudget(m SurfaceMetrics, b SurfaceBudget) []string {
	type item struct {
		name  string
		got   int
		limit int
	}
	checks := []item{
		{"max_http_routes", m.HTTPRoutes, b.MaxHTTPRoutes},
		{"max_event_oneof_variants", m.EventOneofVariants, b.MaxEventOneofVariants},
		{"max_spi_exported_symbols", m.SPIExportedSymbols, b.MaxSPIExportedSymbols},
		{"max_sdk_go_exported_symbols", m.SDKGoExportedSymbols, b.MaxSDKGoExportedSymbols},
		{"max_yaml_config_keys", m.YAMLConfigKeys, b.MaxYAMLConfigKeys},
		{"max_kernel_non_test_loc", m.KernelNonTestLOC, b.MaxKernelNonTestLOC},
		{"max_core_non_test_loc", m.CoreNonTestLOC, b.MaxCoreNonTestLOC},
	}
	var violations []string
	for _, c := range checks {
		if c.limit > 0 && c.got > c.limit {
			violations = append(violations, fmt.Sprintf(
				"%s: 接口面积预算超限 %s = %d > 上限 %d（请先按 docs/vision.md §4.1 削减或等价替换）",
				budgetRelPath, c.name, c.got, c.limit,
			))
		}
	}
	return violations
}

func measureSurface(root string) (SurfaceMetrics, error) {
	var m SurfaceMetrics
	var err error
	if m.HTTPRoutes, err = countProtoRoutes(filepath.Join(root, "proto/yanshi/v1/control_routes.proto")); err != nil {
		return m, err
	}
	if m.EventOneofVariants, err = countEventOneof(filepath.Join(root, "proto/yanshi/v1/event.proto")); err != nil {
		return m, err
	}
	if m.SPIExportedSymbols, err = countExportedSymbols(filepath.Join(root, "spi"), func(rel string) bool {
		return inTree(rel, "memstore", "storagetest")
	}); err != nil {
		return m, err
	}
	if m.SDKGoExportedSymbols, err = countExportedSymbols(filepath.Join(root, "sdk/go"), nil); err != nil {
		return m, err
	}
	yamlKeys := make(map[string]struct{})
	for _, dir := range []string{"server", "spi/config"} {
		if err := collectYAMLKeys(filepath.Join(root, filepath.FromSlash(dir)), yamlKeys); err != nil {
			return m, err
		}
	}
	m.YAMLConfigKeys = len(yamlKeys)
	if m.KernelNonTestLOC, err = countNonTestLOC(filepath.Join(root, "internal/kernel")); err != nil {
		return m, err
	}
	if m.CoreNonTestLOC, err = countNonTestLOC(filepath.Join(root, "internal/kernel/core")); err != nil {
		return m, err
	}
	return m, nil
}

func countProtoRoutes(p string) (int, error) {
	data, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	count := 0
	sc := bufio.NewScanner(strings.NewReader(string(data)))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if strings.HasPrefix(line, "//") {
			continue
		}
		if strings.HasPrefix(line, "path:") {
			count++
		}
	}
	return count, sc.Err()
}

func countEventOneof(p string) (int, error) {
	data, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	inPayload := false
	count := 0
	sc := bufio.NewScanner(strings.NewReader(string(data)))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if strings.HasPrefix(line, "//") || line == "" {
			continue
		}
		if !inPayload {
			if strings.HasPrefix(line, "oneof payload") {
				inPayload = true
			}
			continue
		}
		if strings.HasPrefix(line, "}") {
			break
		}
		if strings.Contains(line, "=") {
			count++
		}
	}
	return count, sc.Err()
}

func countExportedSymbols(dir string, skip func(rel string) bool) (int, error) {
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	fset := token.NewFileSet()
	count := 0
	err := filepath.WalkDir(dir, func(filename string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, filename)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if entry.IsDir() {
			if rel != "." && skip != nil && skip(rel) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(filename, ".go") || strings.HasSuffix(filename, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, filename, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Name.IsExported() {
					count++
				}
			case *ast.GenDecl:
				if d.Tok != token.TYPE {
					continue
				}
				for _, spec := range d.Specs {
					ts, ok := spec.(*ast.TypeSpec)
					if !ok || !ts.Name.IsExported() {
						continue
					}
					count++
					if iface, ok := ts.Type.(*ast.InterfaceType); ok && iface.Methods != nil {
						for _, field := range iface.Methods.List {
							for _, name := range field.Names {
								if name.IsExported() {
									count++
								}
							}
						}
					}
				}
			}
		}
		return nil
	})
	return count, err
}

func collectYAMLKeys(dir string, keys map[string]struct{}) error {
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	fset := token.NewFileSet()
	return filepath.WalkDir(dir, func(filename string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		if !strings.HasSuffix(filename, ".go") || strings.HasSuffix(filename, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, filename, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			st, ok := n.(*ast.StructType)
			if !ok || st.Fields == nil {
				return true
			}
			for _, field := range st.Fields.List {
				if field.Tag == nil {
					continue
				}
				rawTag := strings.Trim(field.Tag.Value, "`")
				yamlTag := reflect.StructTag(rawTag).Get("yaml")
				if yamlTag == "" || yamlTag == "-" {
					continue
				}
				key, _, _ := strings.Cut(yamlTag, ",")
				if key != "" && key != "-" {
					keys[key] = struct{}{}
				}
			}
			return true
		})
		return nil
	})
}

func countNonTestLOC(dir string) (int, error) {
	rootFS, err := os.OpenRoot(dir)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer func() { _ = rootFS.Close() }()
	total := 0
	err = fs.WalkDir(rootFS.FS(), ".", func(rel string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path.Base(rel) == "testdata" {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(rel, ".go") || strings.HasSuffix(rel, "_test.go") {
			return nil
		}
		data, err := rootFS.ReadFile(rel)
		if err != nil {
			return err
		}
		for _, b := range data {
			if b == '\n' {
				total++
			}
		}
		if len(data) > 0 && data[len(data)-1] != '\n' {
			total++
		}
		return nil
	})
	return total, err
}
