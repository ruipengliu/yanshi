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
  yanshi bench  [flags]  压测客户端（docs/design/m2-scale-test.md）
  yanshi eval   [flags]  运行评测集并与基线比较（docs/design/m4-eval.md）
  yanshi eval-ab [flags] 把当前的回归按对照提交的评测结果归类（make eval-ab）
  yanshi export-case [flags]  把一个 Session 导出为评测用例骨架
  yanshi decision-eval [flags]  在固定样本集上离线评估注入判断（docs/design/m6-decisions.md §9）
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
	case "eval":
		err = evalCmd(os.Args[2:])
	case "eval-ab":
		err = evalABCmd(os.Args[2:])
	case "export-case":
		err = exportCaseCmd(os.Args[2:])
	case "decision-eval":
		err = decisionEvalCmd(os.Args[2:])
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
