package server

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"strings"
	"time"
)

// BuildVersion and BuildCommit are injected at link time via -ldflags
// (see deploy/Dockerfile) and reported by `yanshi version`.
var (
	BuildVersion = "dev"
	BuildCommit  = "unknown"
)

// ErrInvalidFlags is returned when CLI flags fail parsing.
var ErrInvalidFlags = errors.New("invalid command flags")

type extraCommand struct {
	name    string
	summary string
	fn      func(context.Context, []string) error
}

// App is the embeddable Yanshi server and operations CLI builder.
type App struct {
	name   string
	reg    *Registry
	extra  map[string]extraCommand
	order  []string
	stdout io.Writer
	stderr io.Writer
}

// NewApp creates an App backed by reg.
func NewApp(reg *Registry) *App {
	return &App{
		name:   "yanshi",
		reg:    reg,
		extra:  make(map[string]extraCommand),
		stdout: os.Stdout,
		stderr: os.Stderr,
	}
}

// SetBinaryName overrides the binary name rendered in Usage and ExitCode diagnostics
// for custom distributions embedding server.App.
func (a *App) SetBinaryName(name string) {
	if trimmed := strings.TrimSpace(name); trimmed != "" {
		a.name = trimmed
	}
}

// SetOutput overrides stdout and stderr writers (primarily for testing).
func (a *App) SetOutput(stdout, stderr io.Writer) {
	if stdout != nil {
		a.stdout = stdout
	}
	if stderr != nil {
		a.stderr = stderr
	}
}

// Stdout returns the configured standard output writer.
func (a *App) Stdout() io.Writer { return a.stdout }

// Stderr returns the configured standard error writer.
func (a *App) Stderr() io.Writer { return a.stderr }

func (a *App) binaryName() string {
	if a != nil && a.name != "" {
		return a.name
	}
	return "yanshi"
}

// RegisterCommand registers an additional CLI subcommand (such as keygen,
// token, conformance, or custom ops tools).
func (a *App) RegisterCommand(name, summary string, fn func(context.Context, []string) error) {
	name = strings.TrimSpace(name)
	if name == "" || fn == nil {
		return
	}
	if _, exists := a.extra[name]; !exists {
		a.order = append(a.order, name)
	}
	a.extra[name] = extraCommand{name: name, summary: summary, fn: fn}
}

// Usage renders the top-level CLI usage summary.
func (a *App) Usage() string {
	bin := a.binaryName()
	var b strings.Builder
	fmt.Fprintf(&b, "usage: %s <command> [flags]\n\n", bin)
	b.WriteString("运行与初始化:\n")
	b.WriteString("  init [flags]               生成 YAML v1 最小配置脚手架（yanshi.yaml、targets/、businesslines/）\n")
	b.WriteString("  serve [flags]              启动 L0 服务（-config / -profile / -roles；无参默认启用 local）\n")
	b.WriteString("\n数据与运维:\n")
	b.WriteString("  doctor [flags]             只读诊断配置、密钥、存储持久性、迁移、冷归档账本与依赖连通性\n")
	b.WriteString("  migrate [flags]            应用存储迁移（使用 -config / -profile 解析目标存储）\n")
	b.WriteString("  outbox <subcommand>        出站事件流运维（例如 rotate-epoch）\n")
	b.WriteString("  healthcheck [flags]        探活 /readyz 或 /livez 端点（适用于 Distroless 容器健康检查）\n")
	b.WriteString("  version [flags]            打印构建版本、提交号与 Go 运行时版本\n")
	if len(a.order) > 0 {
		b.WriteString("\n工具:\n")
		for _, name := range a.order {
			cmd := a.extra[name]
			fmt.Fprintf(&b, "  %-26s %s\n", cmd.name+" [flags]", cmd.summary)
		}
	}
	fmt.Fprintf(&b, "\n运行 %s <command> -h 查看参数。", bin)
	return b.String()
}

// Version prints build metadata (supports -json).
func (a *App) Version(args []string) error {
	fs := flag.NewFlagSet("version", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "以 JSON 格式输出构建信息")
	if err := parseFlags(fs, args, a.stdout, a.stderr); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%w: version accepts flags only", ErrInvalidFlags)
	}
	if *asJSON {
		return json.NewEncoder(a.stdout).Encode(map[string]string{
			"binary":  a.binaryName(),
			"version": BuildVersion,
			"commit":  BuildCommit,
			"go":      runtime.Version(),
		})
	}
	_, err := fmt.Fprintf(a.stdout, "%s %s (commit %s, %s)\n", a.binaryName(), BuildVersion, BuildCommit, runtime.Version())
	return err
}

// Healthcheck probes an HTTP health/readiness endpoint and exits 0 only on HTTP 200.
func (a *App) Healthcheck(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("healthcheck", flag.ContinueOnError)
	endpoint := fs.String("url", "http://127.0.0.1:9090/readyz", "健康检查 HTTP URL（如 /readyz 或 /livez）")
	timeout := fs.Duration("timeout", 3*time.Second, "探测超时时间")
	if err := parseFlags(fs, args, a.stdout, a.stderr); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%w: healthcheck accepts flags only", ErrInvalidFlags)
	}
	if *timeout <= 0 {
		return fmt.Errorf("%w: -timeout must be positive", ErrInvalidFlags)
	}
	probeCtx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, strings.TrimSpace(*endpoint), nil)
	if err != nil {
		return errors.New("healthcheck: invalid url")
	}
	client := &http.Client{
		Timeout:       *timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		return errors.New("healthcheck: endpoint unreachable")
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthcheck: http status %d", resp.StatusCode)
	}
	return nil
}

// Run dispatches a CLI invocation.
func (a *App) Run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		_, _ = fmt.Fprintln(a.stderr, a.Usage())
		return ErrInvalidFlags
	}
	switch args[0] {
	case "-h", "--help", "help":
		_, _ = fmt.Fprintln(a.stdout, a.Usage())
		return nil
	case "init":
		return a.Init(args[1:])
	case "serve":
		return a.Serve(ctx, args[1:])
	case "doctor":
		return a.Doctor(ctx, args[1:])
	case "migrate":
		return a.Migrate(ctx, args[1:])
	case "outbox":
		return a.Outbox(ctx, args[1:])
	case "healthcheck":
		return a.Healthcheck(ctx, args[1:])
	case "version", "--version":
		return a.Version(args[1:])
	default:
		if extra, ok := a.extra[args[0]]; ok {
			return extra.fn(ctx, args[1:])
		}
		_, _ = fmt.Fprintln(a.stderr, a.Usage())
		return ErrInvalidFlags
	}
}

// Main runs the standard Yanshi server CLI with reg and returns the process exit code.
func Main(ctx context.Context, reg *Registry, args []string) int {
	app := NewApp(reg)
	return ExitCode(app, app.Run(ctx, args))
}

// ExitCode maps a Run error to a process exit code and prints diagnostics to stderr.
func ExitCode(app *App, err error) int {
	if err == nil || errors.Is(err, flag.ErrHelp) {
		return 0
	}
	stderr := io.Writer(os.Stderr)
	if app != nil && app.stderr != nil {
		stderr = app.stderr
	}
	_, _ = fmt.Fprintf(stderr, "%s: %v\n", app.binaryName(), err)
	if errors.Is(err, ErrInvalidFlags) {
		return 2
	}
	return 1
}

// parseFlags hides raw invalid argument values from stderr diagnostics (zero-PII CLI).
func parseFlags(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) error {
	fs.SetOutput(io.Discard)
	err := fs.Parse(args)
	if err == nil {
		return nil
	}
	if errors.Is(err, flag.ErrHelp) {
		fs.SetOutput(stdout)
		fs.Usage()
		return flag.ErrHelp
	}
	fs.SetOutput(stderr)
	fs.Usage()
	return ErrInvalidFlags
}
