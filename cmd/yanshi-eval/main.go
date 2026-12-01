// Command yanshi-eval 提供独立评测与只读影子回放。
package main

import (
	"context"
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
	}
	var err error
	switch os.Args[1] {
	case "eval":
		err = evalCmd(os.Args[2:])
	case "eval-ab":
		err = evalABCmd(os.Args[2:])
	case "export-case":
		err = exportCaseCmd(os.Args[2:])
	case "decision-eval":
		err = decisionEvalCmd(os.Args[2:])
	case "replay-observe", "replay-shadow":
		p := newShadowProgram(&deniedShadowExits{})
		os.Exit(p.runCLI(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
	default:
		printUsage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "yanshi-eval:", err)
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Fprintln(os.Stderr, "用法：yanshi-eval {eval|eval-ab|export-case|decision-eval|replay-observe|replay-shadow} [flags]")
	os.Exit(2)
}
