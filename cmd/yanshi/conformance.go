package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/ruipengliu/yanshi/internal/testkit/conformance"
)

func conformanceCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("conformance", flag.ContinueOnError)
	deciderURL := fs.String("decider-url", "", "待测 v1 Decider 根地址（例如 http://127.0.0.1:8090）")
	timeout := fs.Duration("timeout", 30*time.Second, "单个一致性场景超时时长")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	if *deciderURL == "" {
		return errors.New("-decider-url is required")
	}
	report, err := conformance.Run(ctx, conformance.Options{
		DeciderURL: *deciderURL,
		Timeout:    *timeout,
		Out:        os.Stdout,
	})
	if err != nil {
		return err
	}
	if !report.Passed() {
		var failed int
		for _, c := range report.Cases {
			if !c.Passed {
				failed++
			}
		}
		return fmt.Errorf("conformance failed: %d/%d cases failed", failed, len(report.Cases))
	}
	return nil
}
