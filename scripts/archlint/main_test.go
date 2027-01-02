package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const fixtureModule = "github.com/example/yanshi"

func TestRepository(t *testing.T) {
	violations, err := checkArchitecture("../..")
	if err != nil {
		t.Fatal(err)
	}
	if len(violations) > 0 {
		t.Fatalf("仓库存在分层依赖违规：\n%s", strings.Join(violations, "\n"))
	}
}

func TestForbiddenImports(t *testing.T) {
	cases := []struct {
		file    string
		imports []string
		reason  string
	}{
		{"internal/extensions/rogue/bad.go", []string{wiring, "internal/kernel/runtime", "internal/kernel/node", "internal/kernel/workqueue"}, "扩展适配器不得依赖内核装配或执行设施"},
		{"internal/gateway/httpapi/bad.go", []string{wiring, "internal/kernel/runtime", "internal/kernel/effect/pgeffect"}, "网关不得依赖内核装配、执行或效果存储实现"},
		{"internal/gateway/errclass/bad_pg.go", []string{"internal/platform/pg", "internal/kernel/eventlog/pglog"}, "网关不得依赖 PostgreSQL 实现"},
		{"internal/gateway/bad.go", []string{"internal/kernel/runtime"}, "网关不得依赖内核装配、执行或效果存储实现"},
		{"internal/kernel/session/bad_opt.go", []string{"internal/kernel/node", "internal/kernel/outbox", "internal/kernel/janitor"}, "核心内核包不得反向依赖可选能力模块（node/outbox/janitor）"},
		{"internal/kernel/policy/bad.go", []string{authority, wiring, "internal/kernel/service", "internal/kernel/session", "internal/kernel/runtime", "internal/kernel/delegation"}, "L0 披露裁决（policy）不得依赖上层内核包"},
		{"internal/kernel/authority/bad.go", []string{wiring, "internal/kernel/runtime"}, "效果策略（authority）不得依赖装配层或执行调度"},
		{"internal/kernel/runtime/bad_pg.go", []string{"internal/platform/pg", "internal/kernel/eventlog/pglog"}, "执行调度（runtime）不得依赖 PostgreSQL 实现"},
		{"internal/kernel/authority/reverse.go", []string{"internal/gateway", "internal/extensions/httpadapter", "internal/testkit/sim"}, "L1 (kernel) 不得反向导入上层"},
		{"internal/platform/clock/clock.go", []string{"internal/kernel/session"}, "违反五层单向依赖：platform (L0) 不得导入 kernel (L1)"},
		{"internal/platform/clock/clock_test.go", []string{"internal/gateway/httpapi"}, "L0 (platform) 不得反向导入上层"},
		{"internal/kernel/session/state.go", []string{"internal/kernel/effect", "internal/kernel/effect/pgeffect"}, "会话投影不得依赖效果账本"},
		{"internal/kernel/service/storage.go", []string{"internal/platform/pg", "internal/kernel/effect/pgeffect", "internal/kernel/eventlog/pglog"}, "应用服务不得依赖 PostgreSQL 实现"},
		{"internal/kernel/service/svc.go", []string{"internal/gateway/httpapi"}, "L1 (kernel) 不得反向导入上层"},
		{"internal/kernel/service/svc_test.go", []string{"internal/extensions/httpadapter"}, "L1 (kernel) 不得反向导入上层"},
		{"internal/gateway/httpapi/server.go", []string{"internal/extensions/httpadapter"}, "违反五层单向依赖：gateway (L2) 不得导入 extensions (L3)"},
		{"internal/extensions/httpadapter/adapter.go", []string{"internal/testkit/sim"}, "违反五层单向依赖：extensions (L3) 不得导入 testkit (L4)"},
		{"cmd/yanshi/main.go", []string{"internal/testkit/sim"}, "生产命令 cmd 不得导入 testkit"},
		{"api/jcs/jcs.go", []string{"internal/platform/clock"}, "公开契约模块 api 不得导入仓库内其他包"},
		{"sdk/go/adapter/proof.go", []string{"internal/kernel/auth"}, "公开 SDK 不得导入 internal、cmd 或 server"},
		{"spi/config/bad.go", []string{"internal/platform/clock", "server/app"}, "公开契约包 spi 仅允许导入 spi 或 api"},
		{"server/app/bad.go", []string{"cmd/yanshi"}, "装配层 server 不得导入 cmd"},
		{"server/app/bad_testkit.go", []string{"internal/testkit/sim"}, "装配层 server 不得导入 testkit"},
		{"server/bad_pg.go", []string{"internal/platform/pg", "internal/kernel/wiring/pgwiring", "internal/kernel/outbox/pgoutbox"}, "装配层 server 主包不得直接依赖 PostgreSQL 实现（PG 驱动应隔离在 server/builtins）"},
		{"server/builtins/bad_gateway.go", []string{"internal/gateway/httpapi"}, "内置策略实现 server/builtins 不得反向依赖网关层 internal/gateway"},
		{"internal/kernel/wiring/bad_pg.go", []string{"internal/platform/pg", "internal/kernel/eventlog/pglog"}, "内核装配包 wiring 不得直接依赖 PostgreSQL 实现（PG 装配应隔离在 wiring/pgwiring）"},
		{"internal/kernel/service/rev.go", []string{"server/app"}, "L1 (kernel) 不得反向导入上层"},
	}
	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			root := t.TempDir()
			writeFixture(t, root, "go.mod", "module "+fixtureModule+"\n")
			var want, imports []string
			for i, target := range tc.imports {
				importPath := fixtureModule + "/" + target
				imports = append(imports, importPath)
				want = append(want, fmt.Sprintf("%s:%d: %s（%s/%s 导入 %s）", tc.file, i+4, tc.reason, fixtureModule, filepath.ToSlash(filepath.Dir(tc.file)), importPath))
			}
			writeImportFixture(t, root, tc.file, imports...)
			checkFixture(t, root, want)
		})
	}
}

func TestAllowedImports(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "go.mod", "module "+fixtureModule+"\n")
	for p, imports := range map[string][]string{
		"spi/config/source.go":                    {fixtureModule + "/spi", fixtureModule + "/api/yanshi/v1"},
		"internal/kernel/service/svc.go":          {fixtureModule + "/spi/config", fixtureModule + "/internal/platform/clock", fixtureModule + "/api/yanshi/v1"},
		"internal/gateway/httpapi/server.go":      {fixtureModule + "/internal/platform/metrics", fixtureModule + "/internal/kernel/service"},
		"internal/extensions/httpadapter/http.go": {fixtureModule + "/internal/gateway/httpapi", fixtureModule + "/sdk/go/adapter"},
		"internal/testkit/sim/sim.go":             {fixtureModule + "/internal/extensions/httpadapter", fixtureModule + "/internal/kernel/wiring"},
		"server/app.go":                           {fixtureModule + "/spi/config", fixtureModule + "/internal/kernel/wiring", fixtureModule + "/internal/testkit/conformance"},
		"cmd/yanshi/main.go":                      {fixtureModule + "/server", fixtureModule + "/internal/gateway/httpapi", fixtureModule + "/internal/testkit/conformance"},
	} {
		writeImportFixture(t, root, p, imports...)
	}
	checkFixture(t, root, nil)
}

func TestUnknownInternalDirRejected(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "go.mod", "module "+fixtureModule+"\n")
	writeFixture(t, root, "internal/legacy/empty.go", "package legacy\n")
	got, err := checkArchitecture(root)
	if err != nil || len(got) != 1 || !strings.Contains(got[0], "internal/legacy") {
		t.Fatalf("预期拒绝未知 internal 顶层目录，实际: %v, %v", got, err)
	}
}

func checkFixture(t *testing.T, root string, want []string) {
	t.Helper()
	got, err := checkArchitecture(root)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("违规诊断 = %q，预期 %q", got, want)
	}
}

func writeImportFixture(t *testing.T, root, name string, imports ...string) {
	t.Helper()
	var src strings.Builder
	src.WriteString("package fixture\n\nimport (\n")
	for _, importPath := range imports {
		fmt.Fprintf(&src, "\t_ %q\n", importPath)
	}
	src.WriteString(")\n")
	writeFixture(t, root, name, src.String())
}

func writeFixture(t *testing.T, root, name, content string) {
	t.Helper()
	p := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func fixture(t *testing.T, file, body string) []string {
	t.Helper()
	root := t.TempDir()
	writeFixture(t, root, "go.mod", "module "+fixtureModule+"\n")
	writeFixture(t, root, file, "package example\n"+body+"\n")
	got, err := checkArchitecture(root)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestOwnership(t *testing.T) {
	for _, tc := range []struct {
		dir, statement, field string
	}{
		{"internal/gateway/httpapi", "svc.ResolveEffect = resolve", "ResolveEffect"},
		{"internal/extensions/rogue", "_ = service.Service{ResolveEffect: resolve}", "ResolveEffect"},
		{"cmd/yanshi", "_, svc.ResolveEffect = setup()", "ResolveEffect"},
		{"cmd/yanshi", "_ = Service{ResolveEffect: resolve}", "ResolveEffect"},
		{"internal/testkit/sim", "svc.ResolveEffect = nil", "ResolveEffect"},
		{authority, "tool.ApprovalSummary(inv)", "ApprovalSummary"},
		{wiring, "_ = (s.ApprovalSummary)(inv)", "ApprovalSummary"},
		{"internal/extensions/rogue", "o.EffectAdapters = clients", "EffectAdapters"},
		{"internal/gateway/httpapi", "_ = Options{EffectAdapters: clients}", "EffectAdapters"},
		{"internal/gateway", "o.EffectAdapterFactories[id] = factory", "EffectAdapterFactories"},
		{"internal/extensions/httpadapter", "_ = Options{EffectAdapterFactories: factories}", "EffectAdapterFactories"},
	} {
		t.Run(tc.dir+"/"+tc.field, func(t *testing.T) {
			file := tc.dir + "/bad.go"
			got := fixture(t, file, "func bad(){ "+tc.statement+" }")
			if len(got) != 1 || !strings.Contains(got[0], file+":2: "+tc.field+" ") {
				t.Fatalf("未准确定位越权操作 %s: %v", tc.statement, got)
			}
		})
	}
}

func TestAllowedUses(t *testing.T) {
	for file, body := range map[string]string{
		"internal/gateway/assembly.go": `import "github.com/example/yanshi/internal/kernel/wiring"
var core *wiring.Kernel`,
		"internal/extensions/cli/run.go": `import _ "github.com/example/yanshi/internal/kernel/runtime"`,
		"internal/kernel/service/service.go": `type Service struct { ResolveEffect func() }
func use(s Service){ s.ResolveEffect() }`,
		"internal/gateway/httpapi/helper_test.go": `func setup(){svc.ResolveEffect = nil}`,
		"internal/kernel/wiring/install.go":       `func install(){svc.ResolveEffect = resolve}`,
		"internal/kernel/authority/resolve.go":    `var svc = Service{ResolveEffect: resolve}`,
		"internal/testkit/sim/effects.go":         `var o = Options{EffectAdapters: clients}`,
		"cmd/yanshi/run.go":                       `func install(){o.EffectAdapterFactories[id] = factory}`,
	} {
		t.Run(file, func(t *testing.T) {
			if got := fixture(t, file, body); len(got) != 0 {
				t.Fatalf("误报 %v", got)
			}
		})
	}
}

func TestLogFields(t *testing.T) {
	const file = "internal/kernel/example/log.go"
	const imports = `import "log/slog"
import "github.com/example/yanshi/internal/platform/tracing"
`
	for _, tc := range []struct{ statement, want string }{
		{`logger.Warn("x", "err", err)`, "err"},
		{`logger.Error("x", "error", err)`, "error"},
		{`logger.Error("x", "ERR", err)`, "ERR"},
		{`logger.Warn("x", "reason", err.Error())`, ".Error()"},
		{`logger.Warn("x", "detail", err.Error())`, ".Error()"},
		{`logger.Warn(err.Error())`, ".Error()"},
		{`logger.Warn("failed: " + err.Error())`, ".Error()"},
		{`logger.Warn("x", "cause", openErr)`, "原始错误"},
		{`logger.Warn("x", "err_code", rawMsg)`, "err_code"},
		{`logger.Warn("x", "err_code", "13800138000")`, "err_code"},
		{`logger.Info("x", "reason", err)`, "原始错误"},
		{`logger.Info("x", "reason", "failure: "+err.Error())`, ".Error()"},
		{`logger.Info("x", slog.String("session", sid), slog.Any("error", err))`, "error"},
		{`logger.Debug("x", "session", sid, "err_code", err.Error())`, ".Error()"},
		{`slog.WarnContext(ctx, "x", slog.Any("err", err))`, "err"},
		{`log().InfoContext(ctx, "x", slog.String("reason", (err.Error)()))`, ".Error()"},
		{`logger.DebugContext(ctx, "x", slog.Int("count", n), "err_code", other.ErrorCode(err))`, "err_code"},
		{`logger.ErrorContext(ctx, "x", "id", id, slog.String("err_code", rawMsg))`, "err_code"},
		{`logger.Warn("x", slog.Group("request", "error", err))`, "error"},
		{`logger.Warn("x", slog.GroupAttrs("request", slog.Any("err", err)))`, "err"},
		{`logger.Warn("x", slog.Attr{Key: "err", Value: slog.AnyValue(err)})`, "err"},
		{`logger.With("err", err).Warn("x")`, "err"},
		{`slog.With("error", err)`, "error"},
		{`logger.Log(ctx, slog.LevelWarn, "x", "err", err)`, "err"},
		{`logger.LogAttrs(ctx, slog.LevelWarn, "x", slog.Any("err", err))`, "err"},
		{`logger.Warn("x", keyConst, "val", "err", err)`, "err"},
		{`logger.Warn("x", "err_code", 42)`, "err_code"},
		{`logger.Warn("x", "e\x72r", err)`, "err"},
	} {
		t.Run(tc.statement, func(t *testing.T) {
			got := fixture(t, file, imports+"func bad(){ "+tc.statement+" }")
			if len(got) != 1 || !strings.HasPrefix(got[0], file+":4: ") || !strings.Contains(got[0], tc.want) {
				t.Fatalf("日志违规诊断 = %q，预期包含 %q", got, tc.want)
			}
		})
	}
}

func TestAllowedLogFields(t *testing.T) {
	const excluded = `func logError(){ logger.Warn("x", "err", err) }`
	for file, body := range map[string]string{
		"internal/kernel/example/log.go": `import "github.com/example/yanshi/internal/platform/tracing"
func good(){
	logger.Warn("x", "err_code", tracing.ErrorCode(err))
	logger.Info("x", "reason", "session_deleted")
	logger.Info("error", "reason", "err", "err_code", "internal_error")
	logger.Warn("x", tracing.FieldOutcome, "error", "session", sid)
	logger.DebugContext(ctx, "err", "reason", reason)
	_ = err.Error()
}`,
		"internal/gateway/example/log.go": `import t "github.com/example/yanshi/internal/platform/tracing"
import log "log/slog"
func good(){ log.ErrorContext(ctx, "x", log.String("err_code", t.ErrorCode(err))) }`,
		"internal/gateway/httpapi/errors.go": `import "net/http"
func respond(){ http.Error(w, "error", 500) }`,
		"internal/kernel/example/log_test.go": excluded,
		"internal/testkit/sim/log.go":         excluded,
		"cmd/yanshi/log_test.go":              excluded,
	} {
		t.Run(file, func(t *testing.T) {
			if got := fixture(t, file, body); len(got) != 0 {
				t.Fatalf("日志误报 %v", got)
			}
		})
	}
}

func TestCmdLogFieldsRejected(t *testing.T) {
	const body = "import \"log/slog\"\nfunc bad(err error){ slog.Warn(\"boom\", \"err\", err) }"
	got := fixture(t, "cmd/yanshi/bad.go", body)
	if len(got) != 1 || !strings.HasPrefix(got[0], "cmd/yanshi/bad.go:") || !strings.Contains(got[0], "err") {
		t.Fatalf("expected cmd/ zero-PII violation, got %v", got)
	}
}

func TestServerLogFieldsRejected(t *testing.T) {
	const body = "import \"log/slog\"\nfunc bad(err error){ slog.Warn(\"boom\", \"err\", err) }"
	got := fixture(t, "server/bad.go", body)
	if len(got) != 1 || !strings.HasPrefix(got[0], "server/bad.go:") || !strings.Contains(got[0], "err") {
		t.Fatalf("expected server/ zero-PII violation, got %v", got)
	}
}

func TestSPIThirdPartyImportRejected(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "go.mod", "module "+fixtureModule+"\n")
	writeImportFixture(t, root, "spi/bad.go", "github.com/jackc/pgx/v5")
	got, err := checkArchitecture(root)
	if err != nil || len(got) != 1 || !strings.Contains(got[0], "公开契约包 spi 仅允许依赖标准库与 api") {
		t.Fatalf("expected spi third-party import rejection, got %v, %v", got, err)
	}
}

func TestGatewayPGXImportRejected(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "go.mod", "module "+fixtureModule+"\n")
	writeImportFixture(t, root, "internal/gateway/errclass/bad_pgx.go", "github.com/jackc/pgx/v5/pgconn")
	got, err := checkArchitecture(root)
	if err != nil || len(got) != 1 || !strings.Contains(got[0], "网关不得直接依赖 pgx/PostgreSQL 驱动") {
		t.Fatalf("expected gateway pgx import rejection, got %v, %v", got, err)
	}
}
