// Command yanshi 是纯 L0 分布式 Agent 运行时单二进制入口。
// 开源默认构建通过 server.NewRegistry + builtins.RegisterAll 装配全部内置策略；
// 私有云部署仓库只需复用同一模式在独立 main.go 中注册云策略与自定义 Profile。
package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/server/builtins"
)

var errInvalidFlags = server.ErrInvalidFlags

// flag 默认向 stderr 写入解析失败的原始参数和值。只打印注册过的选项及帮助。
func parseFlags(fs *flag.FlagSet, args []string) error {
	output := fs.Output()
	fs.SetOutput(io.Discard)
	err := fs.Parse(args)
	fs.SetOutput(output)
	if err == nil {
		return nil
	}
	if errors.Is(err, flag.ErrHelp) {
		fs.SetOutput(os.Stdout)
		fs.Usage()
		return flag.ErrHelp
	}
	fs.Usage()
	return errInvalidFlags
}

func newApp() *server.App {
	reg := server.NewRegistry()
	builtins.RegisterAll(reg)
	app := server.NewApp(reg)
	app.RegisterCommand("keygen", "生成开发用的业务线密钥对（auth=jwt）", func(_ context.Context, args []string) error { return keygen(args) })
	app.RegisterCommand("token", "用业务线私钥签发令牌", func(_ context.Context, args []string) error { return tokenCmd(args) })
	app.RegisterCommand("conformance", "运行 v1 Decider 协议一致性套件", func(_ context.Context, args []string) error { return conformanceCmd(args) })
	app.RegisterCommand("inspect", "输出严格零 PII 的会话因果与副作用证据树", inspectCmd)
	app.RegisterCommand("explain", "诊断会话屏障冲突、受阻输出与未知副作用对账（严格零 PII）", explainCmd)
	return app
}

func runMain() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	app := newApp()
	return server.ExitCode(app, app.Run(ctx, os.Args[1:]))
}

func main() {
	os.Exit(runMain())
}
