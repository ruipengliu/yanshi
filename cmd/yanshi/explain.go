package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/extensions/cli"
)

func explainCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("explain", flag.ContinueOnError)
	filePath := fs.String("file", "", "离线事件流 JSON 文件路径（支持事件数组或 {\"events\":[...]}）")
	addr := fs.String("addr", "http://127.0.0.1:8080", "在线 Yanshi Gateway 地址（与 -session 配合使用）")
	sessionID := fs.String("session", "", "要诊断的 Session ID（在线模式）")
	businessLine := fs.String("business-line", "", "兼容参数，审计权限由服务令牌决定")
	endUser := fs.String("end-user", "", "兼容参数，不授予审计权限")
	token := fs.String("token", "", "服务端 Bearer 令牌（未设置时读取 YANSHI_TOKEN）")
	proposal := fs.String("proposal", "", "可选：仅筛选指定 proposal_id（支持原始 ID 或 sha256_ 指纹）")
	asJSON := fs.Bool("json", false, "以严格零 PII 的 JSON 格式输出诊断报告")
	timeout := fs.Duration("timeout", 15*time.Second, "在线请求超时")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errInvalidFlags
	}
	if (*filePath == "") == (*sessionID == "") {
		return errors.New("explain requires exactly one of -file or -session")
	}

	var events []*v1.Event
	var err error
	if *filePath != "" {
		raw, err := os.ReadFile(*filePath)
		if err != nil {
			return errors.New("cannot read events file")
		}
		events, err = cli.DecodeEventsJSON(raw)
		if err != nil {
			return err
		}
	} else {
		tok := strings.TrimSpace(*token)
		if tok == "" {
			tok = strings.TrimSpace(os.Getenv("YANSHI_TOKEN"))
		}
		events, err = fetchSessionEvents(ctx, *addr, *sessionID, *businessLine, *endUser, tok, *timeout)
		if err != nil {
			return err
		}
	}

	report := cli.BuildExplainReport(events, *proposal)
	if *filePath == "" {
		report.EvidenceScope = "audit.v1_contiguous"
	}
	return writeExplain(os.Stdout, report, *asJSON)
}

func writeExplain(w io.Writer, report cli.ExplainReport, asJSON bool) error {
	if asJSON {
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(report)
	}
	return cli.RenderExplain(w, report)
}
