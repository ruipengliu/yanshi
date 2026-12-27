package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	adaptermcp "github.com/ruipengliu/yanshi/internal/extensions/mcp"
	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

func configureMCPAccess(roles map[string]bool, dir, adapterURL, token string, client *http.Client, logger *slog.Logger) (capability.MCPSource, *mcpcap.Connector, error) {
	if roles["adapter"] {
		servers, err := mcpcap.LoadDir(dir)
		if err != nil {
			return nil, nil, fmt.Errorf("load MCP servers: %w", err)
		}
		for _, s := range servers {
			logger.Info("MCP server registered", "name", s.Name, "business_line", s.BusinessLine)
		}
		conn := &mcpcap.Connector{Servers: servers, Logger: logger}
		if roles["worker"] && len(servers) > 0 {
			return conn, conn, nil
		}
		return nil, conn, nil
	}
	if !roles["worker"] {
		return nil, nil, nil
	}
	if adapterURL != "" {
		remote, err := adaptermcp.NewRemoteSource(adapterURL, token, client)
		if err != nil {
			return nil, nil, fmt.Errorf("-adapter-url: %w", err)
		}
		return remote, nil, nil
	}
	files, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil {
		return nil, nil, fmt.Errorf("check MCP registrations: %w", err)
	}
	if len(files) > 0 {
		return nil, nil, errors.New("worker role without adapter role cannot connect directly to MCP servers or hold external MCP credentials; run adapter role or set -adapter-url")
	}
	return nil, nil, nil
}

const defaultAdapterAddr = "127.0.0.1:8081"

func adapterListenAddr(roles map[string]bool, addr, token string) (string, error) {
	if !roles["adapter"] {
		if addr != "" {
			return "", errors.New("-adapter-addr requires adapter role")
		}
		return "", nil
	}
	if addr == "" && !roles["worker"] {
		addr = defaultAdapterAddr
	}
	if addr != "" && !loopback(addr) && token == "" {
		return "", errors.New("non-loopback -adapter-addr requires YANSHI_ADAPTER_TOKEN")
	}
	return addr, nil
}

func serveAdapterMux(connector *mcpcap.Connector, token string) http.Handler {
	return adaptermcp.Handler{Source: connector, Token: token}
}

func bindAdapter(addr, token string) (net.Listener, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("adapter listen: %w", err)
	}
	if token == "" && !loopback(ln.Addr().String()) {
		_ = ln.Close()
		return nil, errors.New("non-loopback -adapter-addr requires YANSHI_ADAPTER_TOKEN")
	}
	return ln, nil
}

func (cfg *serveConfig) validateMCPControlled(conn *mcpcap.Connector) error {
	if cfg.adapterJWKSURL != "" {
		u, err := url.Parse(cfg.adapterJWKSURL)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" ||
			strings.ContainsAny(cfg.adapterJWKSURL, "#\\") {
			return errors.New("-adapter-jwks-url requires an HTTPS URL without credentials, fragments or backslashes")
		}
	}
	if !cfg.production || conn == nil || len(conn.Servers) == 0 {
		return nil
	}
	switch {
	case cfg.roles["gateway"] || cfg.roles["worker"]:
		return errors.New("-production forbids active MCP adapter with gateway or worker")
	case (cfg.adapterJWKSFile == "") == (cfg.adapterJWKSURL == ""):
		return errors.New("-production requires exactly one of -adapter-jwks-file or -adapter-jwks-url for MCP")
	case !validA2AURL(cfg.executionCheckURL, true):
		return errors.New("-production requires an HTTPS -execution-check-url for MCP")
	case strings.TrimSpace(os.Getenv("YANSHI_EXECUTION_CHECK_TOKEN")) == "":
		return errors.New("-production requires YANSHI_EXECUTION_CHECK_TOKEN for MCP")
	}
	return nil
}

func (cfg *serveConfig) configureMCPControlled(ctx context.Context, conn *mcpcap.Connector, kernel *wiring.Kernel) error {
	if err := cfg.validateMCPControlled(conn); err != nil {
		return err
	}
	opts := kernel.Options()
	now := opts.Clock.Now
	if keys := opts.Security.KernelKeys; keys != nil && keys.HasExecutionKeys() && (!cfg.production || len(conn.Servers) == 0) {
		controlled, err := mcpcap.NewLocalControlledConfig(keys.JWKS(), now, kernel.Service.CheckExecution)
		if err != nil {
			return err
		}
		conn.Controlled = controlled
		return nil
	}
	if cfg.adapterJWKSFile == "" && cfg.adapterJWKSURL == "" && cfg.executionCheckURL == "" {
		return nil
	}
	if (cfg.adapterJWKSFile == "") == (cfg.adapterJWKSURL == "") || cfg.executionCheckURL == "" {
		return errors.New("controlled MCP requires -execution-check-url and exactly one of -adapter-jwks-file or -adapter-jwks-url")
	}
	checker, err := adapter.NewHTTPExecutionChecker(cfg.executionCheckURL, os.Getenv("YANSHI_EXECUTION_CHECK_TOKEN"), nil)
	if err != nil {
		return err
	}
	controlled := &mcpcap.ControlledConfig{Checker: checker, Now: now, Deduper: adapter.NewMemDeduper(now, 0)}
	if cfg.adapterJWKSFile != "" {
		v, err := adapter.LoadVerifierFromJWKSFile(cfg.adapterJWKSFile, now)
		if err != nil {
			return err
		}
		controlled.Verifier, controlled.ExecutionVerifier = v, v
	} else {
		client := &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		v := adapter.NewJWKSVerifier(cfg.adapterJWKSURL, client, now, 0)
		if err := v.Refresh(ctx); err != nil {
			return err
		}
		controlled.Verifier, controlled.ExecutionVerifier = v, v
	}
	conn.Controlled = controlled
	return nil
}
