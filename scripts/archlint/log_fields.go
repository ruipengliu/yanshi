package main

import (
	"go/ast"
	"go/token"
	"path"
	"regexp"
	"strconv"
	"strings"
)

var safeLogCodePattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,47}$`)

// 按调用形状识别日志，兼容 slog 包函数、Logger 方法和 log() 返回的记录器。
func checkLogFields(file *ast.File, rootModule string, report func(ast.Expr, string)) {
	slogName := importName(file, "log/slog")
	httpName := importName(file, "net/http")
	tracingName := importName(file, rootModule+"/internal/platform/tracing")
	ast.Inspect(file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
		if !ok {
			return true
		}
		start, msgIdx, ok := logCallLayout(sel, slogName, httpName)
		if !ok {
			return true
		}
		if msgIdx >= 0 && msgIdx < len(call.Args) {
			if containsErrorCall(call.Args[msgIdx]) {
				report(call.Args[msgIdx], "日志消息禁止包含 .Error() 原始错误文本，请用 err_code 和 tracing.ErrorCode")
			}
		}
		if len(call.Args) > start {
			checkLogArgs(call.Args[start:], slogName, tracingName, report)
		}
		return true
	})
}

func logCallLayout(sel *ast.SelectorExpr, slogName, httpName string) (start, msgIdx int, ok bool) {
	raw := sel.Sel.Name
	if raw == "Log" || raw == "LogAttrs" {
		return 3, 2, true
	}
	if raw == "With" {
		if isLikelyLogger(sel.X, slogName) {
			return 0, -1, true
		}
		return 0, -1, false
	}
	name, withContext := strings.CutSuffix(raw, "Context")
	switch name {
	case "Debug", "Info", "Warn", "Error":
	default:
		return 0, -1, false
	}
	if id, isIdent := ast.Unparen(sel.X).(*ast.Ident); isIdent && id.Name == httpName && name == "Error" {
		return 0, -1, false // http.Error 写响应。
	}
	start = 1
	if withContext {
		start = 2
	}
	return start, start - 1, true
}

func isLikelyLogger(expr ast.Expr, slogName string) bool {
	switch v := ast.Unparen(expr).(type) {
	case *ast.Ident:
		lower := strings.ToLower(v.Name)
		return v.Name == slogName || strings.Contains(lower, "log")
	case *ast.SelectorExpr:
		return strings.Contains(strings.ToLower(v.Sel.Name), "log")
	case *ast.CallExpr:
		if sel, ok := ast.Unparen(v.Fun).(*ast.SelectorExpr); ok {
			name := strings.ToLower(sel.Sel.Name)
			return strings.Contains(name, "log") || name == "with"
		}
	}
	return false
}

func importName(file *ast.File, importPath string) string {
	for _, spec := range file.Imports {
		if p, _ := strconv.Unquote(spec.Path.Value); p == importPath {
			if spec.Name != nil {
				return spec.Name.Name
			}
			return path.Base(importPath)
		}
	}
	return ""
}

func packageCall(expr ast.Expr, pkg string) (*ast.CallExpr, string) {
	if pkg == "" {
		return nil, ""
	}
	call, ok := ast.Unparen(expr).(*ast.CallExpr)
	if !ok {
		return nil, ""
	}
	sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	if !ok {
		return nil, ""
	}
	id, ok := ast.Unparen(sel.X).(*ast.Ident)
	if !ok || id.Name != pkg {
		return nil, ""
	}
	return call, sel.Sel.Name
}

func isSlogAttrComposite(expr ast.Expr, slogName string) (*ast.CompositeLit, bool) {
	if slogName == "" {
		return nil, false
	}
	lit, ok := ast.Unparen(expr).(*ast.CompositeLit)
	if !ok {
		return nil, false
	}
	sel, ok := ast.Unparen(lit.Type).(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Attr" {
		return nil, false
	}
	id, ok := ast.Unparen(sel.X).(*ast.Ident)
	return lit, ok && id.Name == slogName
}

func extractSlogAttrLiteral(lit *ast.CompositeLit) (key, val ast.Expr, ok bool) {
	if len(lit.Elts) == 2 {
		if _, keyed := lit.Elts[0].(*ast.KeyValueExpr); !keyed {
			return lit.Elts[0], lit.Elts[1], true
		}
	}
	for _, elt := range lit.Elts {
		kv, isKV := elt.(*ast.KeyValueExpr)
		if !isKV {
			continue
		}
		id, isID := kv.Key.(*ast.Ident)
		if !isID {
			continue
		}
		switch id.Name {
		case "Key":
			key = kv.Value
		case "Value":
			val = kv.Value
		}
	}
	return key, val, key != nil && val != nil
}

// 键值对与 slog.Attr 可以混排；常量键（非 slog.Attr 构造器）同样按 (key, value) 成对消费，防止错位。
func checkLogArgs(args []ast.Expr, slogName, tracingName string, report func(ast.Expr, string)) {
	for len(args) > 0 {
		first := args[0]
		args = args[1:]
		if attr, name := packageCall(first, slogName); attr != nil {
			if (name == "Group" || name == "GroupAttrs") && len(attr.Args) > 1 {
				checkLogArgs(attr.Args[1:], slogName, tracingName, report)
				continue
			}
			if len(attr.Args) == 2 {
				checkLogPair(attr.Args[0], attr.Args[1], tracingName, report)
			}
			continue
		}
		if comp, ok := isSlogAttrComposite(first, slogName); ok {
			if key, val, ok := extractSlogAttrLiteral(comp); ok {
				checkLogPair(key, val, tracingName, report)
			}
			continue
		}
		if _, name := packageCall(first, tracingName); name != "" && name != "ErrorCode" {
			// tracing.Session(...) 等受控属性构造器占单个槽位。
			continue
		}
		// 其余情况若仍有配对值，则按 (key, value) 成对消费（支持常量键，避免错位漏报/误报）。
		if len(args) == 0 {
			if containsErrorCall(first) {
				report(first, "日志属性禁止包含 .Error() 原始错误文本，请用 err_code 和 tracing.ErrorCode")
			}
			break
		}
		val := args[0]
		args = args[1:]
		checkLogPair(first, val, tracingName, report)
	}
}

func checkLogPair(key, value ast.Expr, tracingName string, report func(ast.Expr, string)) {
	if containsErrorCall(value) {
		report(value, "日志字段禁止包含 .Error() 原始错误文本，请用 err_code 和 tracing.ErrorCode")
		return
	}
	var field string
	if lit, ok := ast.Unparen(key).(*ast.BasicLit); ok && lit.Kind == token.STRING {
		field, _ = strconv.Unquote(lit.Value)
	}
	lower := strings.ToLower(field)
	switch lower {
	case "err", "error":
		report(key, "日志 "+field+" 字段禁止使用，请用 err_code 和 tracing.ErrorCode")
		return
	case "err_code":
		if s, ok := ast.Unparen(value).(*ast.BasicLit); ok && s.Kind == token.STRING {
			if code, err := strconv.Unquote(s.Value); err == nil && safeLogCodePattern.MatchString(code) {
				return
			}
			report(value, "日志 err_code 字面量须为受控枚举（^[a-z][a-z0-9_-]{0,47}$）")
			return
		}
		if call, name := packageCall(value, tracingName); name != "ErrorCode" || len(call.Args) != 1 {
			report(key, "日志 err_code 只允许受控枚举字面量或 tracing.ErrorCode")
		}
		return
	}
	if isRawErrorExpr(value, tracingName) {
		report(value, "日志字段禁止直接记录原始错误，请用 err_code 和 tracing.ErrorCode")
	}
}

func containsErrorCall(expr ast.Expr) bool {
	for node := range ast.Preorder(expr) {
		if c, ok := node.(*ast.CallExpr); ok && len(c.Args) == 0 {
			if sel, ok := ast.Unparen(c.Fun).(*ast.SelectorExpr); ok && sel.Sel.Name == "Error" {
				return true
			}
		}
	}
	return false
}

func isRawErrorExpr(expr ast.Expr, tracingName string) bool {
	if call, name := packageCall(expr, tracingName); name == "ErrorCode" && len(call.Args) == 1 {
		return false
	}
	switch v := ast.Unparen(expr).(type) {
	case *ast.Ident:
		return isErrorIdentName(v.Name)
	case *ast.SelectorExpr:
		return v.Sel.Name == "Err" || strings.HasSuffix(v.Sel.Name, "Err")
	case *ast.CallExpr:
		// slog.AnyValue(err) 等包装仍视为原始错误。
		if sel, ok := ast.Unparen(v.Fun).(*ast.SelectorExpr); ok && sel.Sel.Name == "AnyValue" && len(v.Args) == 1 {
			return isRawErrorExpr(v.Args[0], tracingName)
		}
	}
	return false
}

func isErrorIdentName(name string) bool {
	return name == "err" || name == "serr" || (len(name) > 3 && strings.HasSuffix(name, "Err"))
}
