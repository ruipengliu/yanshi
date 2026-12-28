// Command yanshi 是纯 L0 分布式 Agent 运行时单二进制入口。
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
)

const usageText = `usage: yanshi <command> [flags]

运行与交互:
  init [flags]               生成最小可运行的声明式开发脚手架（yanshi.yaml、targets/、businesslines/）
  serve [flags]              启动服务（gateway / worker / sandbox / janitor / adapter，默认全角色）
  chat [flags]               命令行对话客户端（v2 协议）
  node [flags]               模拟电脑上的 HostApp，把共享目录作为 Node 接入

数据与运维:
  migrate [flags]            应用 PostgreSQL 迁移（生产中作为发布前的独立任务，serve 以 -migrate=false 启动）
  reshard [purge-fenced]     在线 Pre-Copy + 排空迁槽；purge-fenced 清理已封写源槽位
  outbox <subcommand>        出站事件流运维（例如 rotate-epoch）

身份与密钥:
  keygen [flags]             生成开发用的业务线密钥对（serve -auth jwt）
  token [flags]              用业务线私钥签发令牌

验证与压测:
  conformance [flags]        运行 v2 Decider 协议一致性套件
  bench echo                 启动回环压测决策器并打印临时目标配置
  bench [flags]              按执行终态或首条公开回复统计压测结果

运行 yanshi <command> -h 查看参数。`

var errInvalidFlags = errors.New("invalid command flags")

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

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, usageText)
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "-h", "--help", "help":
		_, _ = fmt.Fprintln(os.Stdout, usageText)
		os.Exit(0)
	case "init":
		err = initCmd(os.Args[2:])
	case "serve":
		err = serve(os.Args[2:])
	case "migrate":
		err = migrateCmd(os.Args[2:])
	case "reshard":
		err = reshardCmd(os.Args[2:])
	case "outbox":
		err = outboxCmd(os.Args[2:])
	case "keygen":
		err = keygen(os.Args[2:])
	case "token":
		err = tokenCmd(os.Args[2:])
	case "node":
		err = nodeCmd(os.Args[2:])
	case "chat":
		err = chat(os.Args[2:])
	case "conformance":
		err = conformanceCmd(os.Args[2:])
	case "bench":
		err = benchCmd(os.Args[2:])
	default:
		fmt.Fprintln(os.Stderr, usageText)
		os.Exit(2)
	}
	if err == nil || errors.Is(err, flag.ErrHelp) {
		return
	}
	fmt.Fprintln(os.Stderr, "yanshi:", err)
	if errors.Is(err, errInvalidFlags) {
		os.Exit(2)
	}
	os.Exit(1)
}
