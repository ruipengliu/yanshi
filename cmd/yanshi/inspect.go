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

	"github.com/ruipengliu/yanshi/api/controljson"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
)

func inspectCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("inspect", flag.ContinueOnError)
	filePath := fs.String("file", "", "离线事件流 JSON 文件路径（支持事件数组或 {\"events\":[...]}）")
	addr := fs.String("addr", "http://127.0.0.1:8080", "在线 Yanshi Gateway 地址（与 -session 配合使用）")
	sessionID := fs.String("session", "", "要检视的 Session ID（在线模式）")
	businessLine := fs.String("business-line", "", "兼容参数，审计权限由服务令牌决定")
	endUser := fs.String("end-user", "", "兼容参数，不授予审计权限")
	token := fs.String("token", "", "服务端 Bearer 令牌（未设置时读取 YANSHI_TOKEN）")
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

	report := cli.BuildSessionReport(events)
	if *filePath == "" {
		report.EvidenceScope = "audit.v1_contiguous"
	}
	return writeInspect(os.Stdout, report, *asJSON)
}

func writeInspect(w io.Writer, report cli.SessionReport, asJSON bool) error {
	if asJSON {
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(report)
	}
	return cli.RenderInspect(w, report)
}

func fetchSessionEvents(ctx context.Context, addr, sessionID, businessLine, endUser, token string, timeout time.Duration) ([]*v1.Event, error) {
	base, err := url.Parse(strings.TrimRight(addr, "/"))
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" {
		return nil, errors.New("invalid -addr URL")
	}
	endpoint := base.String() + "/v1/sessions/" + url.PathEscape(sessionID) + "/events"
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	client := &http.Client{Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	var events []*v1.Event
	var after, through uint64
	for {
		pageURL := fmt.Sprintf("%s?event_view=audit.v1&after=%d", endpoint, after)
		if through != 0 {
			pageURL += fmt.Sprintf("&audit_through=%d", through)
		}
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, pageURL, nil)
		if err != nil {
			return nil, errors.New("invalid gateway request")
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
		body, err := readAuditPage(client, req)
		if err != nil {
			return nil, err
		}
		var meta struct {
			Through controljson.Uint64 `json:"audit_through"`
			Next    controljson.Uint64 `json:"next_after"`
		}
		if json.Unmarshal(body, &meta) != nil || meta.Through == 0 || (through != 0 && through != uint64(meta.Through)) {
			return nil, errors.New("missing or inconsistent audit watermark")
		}
		through = uint64(meta.Through)
		page, err := cli.DecodeEventsJSON(body)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			return nil, errors.New("empty audit page")
		}
		for _, ev := range page {
			if ev.GetSeq() != after+1 || ev.GetSeq() > through || ev.GetSessionId() != feed.AuditID(sessionID) {
				return nil, errors.New("invalid audit sequence or session")
			}
			after = ev.GetSeq()
		}
		events = append(events, page...)
		if after == through && meta.Next == 0 {
			return events, nil
		}
		if uint64(meta.Next) != after || after >= through {
			return nil, errors.New("invalid audit cursor")
		}
	}
}

func readAuditPage(client *http.Client, req *http.Request) ([]byte, error) {
	resp, err := client.Do(req)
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
		return nil, errors.New("cannot read audit page")
	}
	if len(body) > maxEventsBytes {
		return nil, errors.New("events payload exceeds 16 MiB limit")
	}
	return body, nil
}
