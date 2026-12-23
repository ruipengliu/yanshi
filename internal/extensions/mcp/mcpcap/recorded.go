package mcpcap

import (
	"context"
	"fmt"
	"path"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ruipengliu/yanshi/internal/kernel/capability"
)

// RecordedServer 保存用于还原工具目录的登记与声明。它没有连接地址或凭据。
type RecordedServer struct {
	Name         string      `json:"name"`
	BusinessLine string      `json:"business_line"`
	Allow        []string    `json:"allow,omitempty"`
	NoApproval   []string    `json:"no_approval,omitempty"`
	Tools        []*mcp.Tool `json:"tools"`
}

type RecordedCatalog []RecordedServer

func (rc RecordedCatalog) Tools(_ context.Context, businessLine string, patterns []string) ([]capability.Tool, error) {
	var out []capability.Tool
	for _, row := range rc {
		if row.BusinessLine != businessLine {
			continue
		}
		globs, err := serverGlobs(row.Name, patterns)
		if err != nil {
			return nil, err
		}
		s := Server{Name: row.Name}
		s.Tools.NoApproval = row.NoApproval
		for _, t := range row.Tools {
			if t == nil {
				return nil, fmt.Errorf("missing recorded MCP tool")
			}
			if matchAny(globs, t.Name) && (len(row.Allow) == 0 || matchAny(row.Allow, t.Name)) {
				spec, _ := toolSpec(s, t)
				out = append(out, capability.Tool{Spec: spec})
			}
		}
	}
	return out, nil
}

func serverGlobs(server string, patterns []string) ([]string, error) {
	var globs []string
	for _, p := range patterns {
		srv, glob, ok := strings.Cut(p, "/")
		if !ok {
			return nil, fmt.Errorf("bad MCP capability pattern %q: want mcp:<server>/<glob>", capability.MCPPrefix+p)
		}
		if m, _ := path.Match(srv, server); m {
			globs = append(globs, glob)
		}
	}
	return globs, nil
}
