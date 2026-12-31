package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
)

func inspectCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("inspect", flag.ContinueOnError)
	filePath := fs.String("file", "", "离线事件流 JSON 文件路径（支持事件数组或 {\"events\":[...]}）")
	addr := fs.String("addr", "http://127.0.0.1:8080", "在线 Yanshi Gateway 地址（与 -session 配合使用）")
	sessionID := fs.String("session", "", "要检视的 Session ID（在线模式）")
	businessLine := fs.String("business-line", "", "业务线标识（auth=none 开发模式可选）")
	endUser := fs.String("end-user", "", "终端用户标识（auth=none 开发模式可选）")
	token := fs.String("token", "", "鉴权 Bearer 令牌（未设置时读取 YANSHI_TOKEN）")
	asJSON := fs.Bool("json", false, "以严格零 PII 的 JSON 格式输出因果报告")
	timeout := fs.Duration("timeout", 15*time.Second, "在线请求超时")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errInvalidFlags
	}
	if (*filePath == "") == (*sessionID == "") {
		return errors.New("inspect requires exactly one of -file or -session")
	}

	var raw []byte
	var err error
	if *filePath != "" {
		raw, err = os.ReadFile(*filePath)
		if err != nil {
			return fmt.Errorf("read events file: %w", err)
		}
	} else {
		tok := strings.TrimSpace(*token)
		if tok == "" {
			tok = strings.TrimSpace(os.Getenv("YANSHI_TOKEN"))
		}
		raw, err = fetchSessionEvents(ctx, *addr, *sessionID, *businessLine, *endUser, tok, *timeout)
		if err != nil {
			return err
		}
	}

	events, err := cli.DecodeEventsJSON(raw)
	if err != nil {
		return err
	}
	report := cli.BuildSessionReport(events)
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(report)
	}
	return cli.RenderSessionReport(os.Stdout, report)
}

func fetchSessionEvents(ctx context.Context, addr, sessionID, businessLine, endUser, token string, timeout time.Duration) ([]byte, error) {
	base, err := url.Parse(strings.TrimRight(addr, "/"))
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" {
		return nil, errors.New("invalid -addr URL")
	}
	endpoint := base.String() + "/v1/sessions/" + url.PathEscape(sessionID) + "/events"
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if businessLine != "" {
		req.Header.Set("X-Business-Line", businessLine)
	}
	if endUser != "" {
		req.Header.Set("X-End-User", endUser)
	}
	resp, err := (&http.Client{Timeout: timeout}).Do(req)
	if err != nil {
		return nil, errors.New("gateway request failed")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("gateway returned HTTP %d", resp.StatusCode)
	}
	const maxEventsBytes = 16 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxEventsBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxEventsBytes {
		return nil, errors.New("events payload exceeds 16 MiB limit")
	}
	return body, nil
}
