package main

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"

	adaptermcp "github.com/ruipengliu/yanshi/internal/extensions/mcp"
	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func defaultMCPPageOptions(budget int) any {
	return map[string]any{
		"limit":     500,
		"max_chars": 6000,
		"gap_ms":    300000,
		"max_bytes": max(budget, 4096),
	}
}

func configureMCPAccess(roles map[string]bool, dir, adapterURL, token string, client *http.Client, logger *slog.Logger) (capability.MCPSource, *mcpcap.Connector, error) {
	if roles["adapter"] {
		servers, err := mcpcap.LoadDir(dir)
		if err != nil {
			return nil, nil, fmt.Errorf("load MCP servers: %w", err)
		}
		for _, s := range servers {
			logger.Info("MCP server registered", "name", s.Name, "business_line", s.BusinessLine)
		}
		conn := &mcpcap.Connector{Servers: servers, PageOptions: defaultMCPPageOptions, Logger: logger}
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
	return adaptermcp.Handler{
		Source: connector, Token: token,
		RestoreContext: func(inv *capability.Invocation, seq uint64, _ int) {
			if seq != 0 {
				inv.State = &session.State{Seq: seq}
			}
		},
	}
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
