package server

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
)

// ErrInvalidFlags is returned when CLI flags fail parsing.
var ErrInvalidFlags = errors.New("invalid command flags")

type extraCommand struct {
	name    string
	summary string
	fn      func(context.Context, []string) error
}

// App is the embeddable Yanshi server and operations CLI builder.
// Open-source cmd/yanshi and private company-cloud binaries both construct an
// App with their Registry and delegate CLI execution to App.Run or server.Main.
type App struct {
	reg    *Registry
	extra  map[string]extraCommand
	order  []string
	stdout io.Writer
	stderr io.Writer
}

// NewApp creates an App backed by reg.
func NewApp(reg *Registry) *App {
	return &App{
		reg:    reg,
		extra:  make(map[string]extraCommand),
		stdout: os.Stdout,
		stderr: os.Stderr,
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

// RegisterCommand registers an additional CLI subcommand (such as chat, node,
// keygen, token, conformance, bench, or company-internal ops tools).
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
	var b strings.Builder
	b.WriteString("usage: yanshi <command> [flags]\n\n")
	b.WriteString("运行与初始化:\n")
	b.WriteString("  init [flags]               生成 YAML v2 声明式配置脚手架（yanshi.yaml、targets/、businesslines/）\n")
	b.WriteString("  serve [flags]              启动服务（-config / -profile / -roles；无参默认启用 local Profile）\n")
	b.WriteString("\n数据与运维:\n")
	b.WriteString("  migrate [flags]            应用存储迁移（使用 -config / -profile 解析目标存储）\n")
	b.WriteString("  reshard [purge-fenced]     在线 Pre-Copy + 排空迁槽；purge-fenced 清理已封写源槽位\n")
	b.WriteString("  outbox <subcommand>        出站事件流运维（例如 rotate-epoch）\n")
	if len(a.order) > 0 {
		b.WriteString("\n工具与交互:\n")
		for _, name := range a.order {
			cmd := a.extra[name]
			fmt.Fprintf(&b, "  %-26s %s\n", cmd.name+" [flags]", cmd.summary)
		}
	}
	b.WriteString("\n运行 yanshi <command> -h 查看参数。")
	return b.String()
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
	case "migrate":
		return a.Migrate(ctx, args[1:])
	case "reshard":
		return a.Reshard(ctx, args[1:])
	case "outbox":
		return a.Outbox(ctx, args[1:])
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
	_, _ = fmt.Fprintln(stderr, "yanshi:", err)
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
