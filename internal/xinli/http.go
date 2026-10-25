package xinli

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"maps"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"yanshi/internal/mcpcap"
)

type HTTPOptions struct {
	// Tokens 按业务线配置独立凭证；没有凭证的业务线不会接受任何请求。
	Tokens map[string]string
}

func authorized(tokens map[string]string, bl, auth string) bool {
	got, ok := strings.CutPrefix(auth, "Bearer ")
	if !ok || got == "" {
		return false
	}
	if bl != "" {
		want := tokens[bl]
		return want != "" && subtle.ConstantTimeCompare([]byte(want), []byte(got)) == 1
	}
	for _, want := range tokens {
		if want != "" && subtle.ConstantTimeCompare([]byte(want), []byte(got)) == 1 {
			return true
		}
	}
	return false
}

// Handler 每次调用都核对凭证与平台身份；MCP 传输不承担持久状态，重启后可重新连接。
func (x *Server) Handler(opts HTTPOptions) http.Handler {
	opts.Tokens = maps.Clone(opts.Tokens)
	srv := mcp.NewServer(&mcp.Implementation{Name: "xinli", Version: "2"}, nil)
	for _, def := range tools {
		t := *def.tool
		write := t.Annotations == nil || !t.Annotations.ReadOnlyHint
		if t.Annotations == nil || !t.Annotations.ReadOnlyHint {
			t.Annotations = &mcp.ToolAnnotations{IdempotentHint: true}
		}
		srv.AddTool(&t, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			meta := func(k string) string { v, _ := req.Params.Meta["yanshi/"+k].(string); return v }
			bl, eu, sid := meta("business_line"), meta("end_user"), meta("session")
			var h http.Header
			if req.Extra != nil {
				h = req.Extra.Header
			}
			if !authorized(opts.Tokens, bl, h.Get("Authorization")) || bl == "" || eu == "" || sid == "" || h.Get("X-Yanshi-Business-Line") != bl || h.Get("X-Yanshi-End-User") != eu || h.Get("X-Yanshi-Session") != sid {
				return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: "xinli: caller identity does not match authenticated headers"}}}, nil
			}
			if write && meta("call_id") == "" {
				return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: "xinli: call id is required for writes"}}}, nil
			}
			var cites []mcpcap.Citation
			for _, c := range citations(req.Params.Meta["yanshi/captures"]) {
				cites = append(cites, c)
			}
			out, err := x.Invoke(ctx, Request{Owner: Owner{bl, eu}, SessionID: sid, CallID: meta("call_id"), Tool: req.Params.Name, Arguments: req.Params.Arguments, Citations: cites})
			if err != nil {
				out = "xinli: business data operation failed"
				if errors.Is(err, ErrDeleted) {
					out = "xinli: end user data has been deleted"
				}
			}
			return &mcp.CallToolResult{IsError: err != nil, Content: []mcp.Content{&mcp.TextContent{Text: out}}}, nil
		})
	}
	transport := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, &mcp.StreamableHTTPOptions{Stateless: true})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !authorized(opts.Tokens, "", r.Header.Get("Authorization")) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 2<<20)
		transport.ServeHTTP(w, r)
	})
}

// Start 供同进程装配使用：MCP 仍走真实 HTTP，数据来自传入的 Store，凭证不落盘、不出日志。
func Start(ctx context.Context, store Store, businessLines ...string) (*Server, error) {
	x := New(store)
	if err := x.Start(ctx, businessLines...); err != nil {
		return nil, err
	}
	return x, nil
}

func (x *Server) Start(ctx context.Context, businessLines ...string) error {
	x.ctx = ctx
	tokens := map[string]string{}
	for _, bl := range businessLines {
		if bl == "" {
			return errors.New("xinli: business line is required")
		}
		if tokens[bl] != "" {
			return errors.New("xinli: duplicate business line")
		}
		var key [32]byte
		if _, err := rand.Read(key[:]); err != nil {
			return err
		}
		token := hex.EncodeToString(key[:])
		tokens[bl] = token
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	hs := &http.Server{Handler: x.Handler(HTTPOptions{Tokens: tokens}), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = hs.Serve(ln) }()
	go func() { <-ctx.Done(); _ = hs.Close() }()
	for _, bl := range businessLines {
		s := mcpcap.Server{Name: "xinli", BusinessLine: bl, URL: "http://" + ln.Addr().String(), Headers: map[string]string{"Authorization": "Bearer " + tokens[bl]}, Timeout: 30 * time.Second, CiteCaptures: true}
		s.Tools.NoApproval = []string{"file_exchange", "file_day", "set_status", "update_commitments", "propose_merge", "file_week"}
		x.Servers = append(x.Servers, s)
	}
	return nil
}
