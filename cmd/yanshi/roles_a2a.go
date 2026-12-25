package main

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/a2a"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

func configureA2A(ctx context.Context, cfg *serveConfig, token string, localCheck adapter.ExecutionChecker, logger *slog.Logger) (a2a.Handler, func(), error) {
	if strings.TrimSpace(token) == "" {
		return a2a.Handler{}, nil, errors.New("A2A requires YANSHI_ADAPTER_TOKEN")
	}
	clk := clock.Real{}
	controlled, err := cfg.a2aControlled(ctx, localCheck, clk.Now)
	if err != nil {
		return a2a.Handler{}, nil, err
	}
	dsn := os.Getenv("YANSHI_A2A_DSN")
	if dsn == "" {
		return a2a.Handler{}, nil, errors.New("A2A requires its own YANSHI_A2A_DSN")
	}
	file, err := os.Open(filepath.Clean(cfg.a2aConfig)) //nolint:gosec // G703: operator-supplied CLI config path
	if err != nil {
		return a2a.Handler{}, nil, errors.New("open A2A registrations")
	}
	defer func() { _ = file.Close() }()
	registrations, err := readA2ARegistrations(file)
	if err != nil {
		return a2a.Handler{}, nil, err
	}
	store, err := a2a.OpenPG(ctx, dsn)
	if err != nil {
		return a2a.Handler{}, nil, errors.New("open A2A private store")
	}
	adapter, err := a2a.New(registrations, store, controlled, clk, nil)
	if err != nil {
		store.Close()
		return a2a.Handler{}, nil, err
	}
	cleanupCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			pruneCtx, stop := context.WithTimeout(cleanupCtx, 10*time.Second)
			err := adapter.Prune(pruneCtx)
			stop()
			if err != nil && cleanupCtx.Err() == nil {
				logger.Warn("A2A claim cleanup failed")
			}
			select {
			case <-cleanupCtx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return a2a.Handler{Adapter: adapter, Token: token}, func() {
		cancel()
		<-done
		store.Close()
	}, nil
}

// 多读一个字节才能区分文件结尾与读取上限。登记中含有凭据，不在错误里回显原文。
func readA2ARegistrations(r io.Reader) ([]a2a.Registration, error) {
	const maxBytes = 1 << 20
	data, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	var entries []a2a.Registration
	if err != nil || len(data) > maxBytes || jsonv2.Unmarshal(data, &entries, jsonv2.RejectUnknownMembers(true),
		jsonv2.MatchCaseInsensitiveNames(true), json.MatchCaseSensitiveDelimiter(true)) != nil || entries == nil {
		return nil, errors.New("invalid A2A registrations")
	}
	return entries, nil
}

// 同进程开发模式在内核装配后、启动服务前接通复核入口。
type localA2ACheck struct{ svc *service.Service }

func (c *localA2ACheck) CheckExecution(ctx context.Context, req *v2.ExecutionCheckRequest) (*v2.ExecutionCheckResponse, error) {
	if c.svc == nil {
		return nil, adapter.ErrExecutionDenied
	}
	return c.svc.CheckExecution(ctx, req, service.ExecutionCaller{Kind: service.CallerAdapter, Unrestricted: true})
}

func (cfg *serveConfig) a2aControlled(ctx context.Context, localCheck adapter.ExecutionChecker, now func() time.Time) (a2a.ControlledConfig, error) {
	var controlled a2a.ControlledConfig
	path := cfg.adapterJWKSFile
	if path == "" {
		path = os.Getenv("YANSHI_A2A_JWKS_FILE")
	}
	if (path == "") == (cfg.adapterJWKSURL == "") {
		return controlled, errors.New("A2A requires exactly one JWKS file or URL")
	}
	if path != "" {
		verifier, err := adapter.LoadVerifierFromJWKSFile(path, now)
		if err != nil {
			return controlled, errors.New("invalid A2A public JWKS file")
		}
		controlled.Verifier, controlled.ExecutionVerifier = verifier, verifier
	} else {
		u, err := url.Parse(cfg.adapterJWKSURL)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || strings.ContainsAny(cfg.adapterJWKSURL, "#\\") {
			return controlled, errors.New("invalid A2A HTTPS -adapter-jwks-url")
		}
		client := &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		verifier := adapter.NewJWKSVerifier(cfg.adapterJWKSURL, client, now, 0)
		if err := verifier.Refresh(ctx); err != nil {
			return controlled, err
		}
		controlled.Verifier, controlled.ExecutionVerifier = verifier, verifier
	}
	if cfg.executionCheckURL != "" {
		token := os.Getenv("YANSHI_EXECUTION_CHECK_TOKEN")
		if cfg.production && (!validA2AURL(cfg.executionCheckURL, true) || strings.TrimSpace(token) == "") {
			return controlled, errors.New("production A2A requires HTTPS -execution-check-url and YANSHI_EXECUTION_CHECK_TOKEN")
		}
		checker, err := adapter.NewHTTPExecutionChecker(cfg.executionCheckURL, token, nil)
		if err != nil {
			return controlled, err
		}
		controlled.Checker = checker
	} else if !cfg.production && cfg.roles["adapter"] && len(cfg.roles) > 1 && localCheck != nil {
		controlled.Checker = localCheck
	} else {
		return controlled, errors.New("A2A requires -execution-check-url")
	}
	return controlled, nil
}
