// Command yanshi 是单二进制入口：serve 启动全部组件，chat 是命令行客户端。
package main

import (
	"fmt"
	"os"
)

const usageText = `usage:
  yanshi serve [flags]   启动单进程服务（API + Worker）
  yanshi migrate [flags] 应用 PostgreSQL 迁移（生产中作为发布前的独立任务，serve 以 -migrate=false 启动）
  yanshi chat  [flags]   命令行对话客户端
  yanshi node  [flags]   模拟电脑上的 HostApp，把共享目录作为 Node 接入
  yanshi keygen [flags]  生成开发用的业务线密钥对（serve -auth jwt）
  yanshi token  [flags]  用业务线私钥签发令牌
  yanshi bench  [flags]  压测客户端（docs/operations/benchmarks.md）
  yanshi looptest [flags]       运行外部循环一致性套件（ADR-0062 第 8 条）

运行 yanshi <command> -h 查看参数。`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, usageText)
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "serve":
		err = serve(os.Args[2:])
	case "migrate":
		err = migrateCmd(os.Args[2:])
	case "chat":
		err = chat(os.Args[2:])
	case "node":
		err = nodeCmd(os.Args[2:])
	case "keygen":
		err = keygen(os.Args[2:])
	case "token":
		err = tokenCmd(os.Args[2:])
	case "bench":
		err = benchCmd(os.Args[2:])
	case "eval", "eval-ab", "export-case", "decision-eval", "replay-observe", "replay-shadow":
		fmt.Fprintf(os.Stderr, "请使用 yanshi-eval %s（make build-yanshi-eval）\n", os.Args[1])
		os.Exit(2)
	case "looptest":
		err = looptestCmd(os.Args[2:])
	default:
		fmt.Fprintln(os.Stderr, usageText)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "yanshi:", err)
		os.Exit(1)
	}
}
