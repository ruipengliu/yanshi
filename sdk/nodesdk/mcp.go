package nodesdk

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os/exec"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// 本文件把本机的 MCP Server 桥接为设备 Capability：
// 调用沿用设备节点的全部机制（Inbox、离线挂起、call_id 去重、审批），数据与凭证留在本机。

// MaxMCPText is the maximum text size included from a single MCP tool result; longer text is truncated with a notice.
const MaxMCPText = 64 << 10

var unsafeName = regexp.MustCompile(`[^a-zA-Z0-9_-]+`)

// SafeName normalizes s to tool-name-safe characters ([a-zA-Z0-9_-]) within limit bytes.
// Already compliant names are returned unchanged; otherwise s is normalized, truncated, and suffixed
// with a short hash of the original name to avoid collisions such as "a.b" vs "a_b".
func SafeName(s string, limit int) string {
	if s != "" && len(s) <= limit && !unsafeName.MatchString(s) {
		return s
	}
	clean := strings.Trim(unsafeName.ReplaceAllString(s, "_"), "_")
	if clean == "" {
		clean = "tool"
	}
	h := shortHash(s)
	if keep := limit - len(h) - 1; len(clean) > keep {
		clean = clean[:max(keep, 1)]
	}
	return clean + "_" + h
}

func shortHash(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:3])
}

// MCPRisk maps MCP tool annotations to risk level and idempotency.
// Only read-only tools skip approval by default; annotations from third-party servers are treated as hints.
func MCPRisk(t *mcp.Tool) (risk v2.Risk, idempotent bool) {
	a := t.Annotations
	if a != nil && a.ReadOnlyHint {
		return v2.Risk_RISK_LOW, true
	}
	return v2.Risk_RISK_HIGH, a != nil && a.IdempotentHint
}

// MCPDestructive reports whether the tool explicitly declares destructiveHint: true.
// (Unspecified annotations default to true in the MCP spec, but do not count as explicit.)
func MCPDestructive(t *mcp.Tool) bool {
	return t.Annotations != nil && t.Annotations.DestructiveHint != nil && *t.Annotations.DestructiveHint
}

// Uploader stores binary content as an artifact and returns a referencing ContentBlock.
// When nil, binary content is represented only as descriptive text.
type Uploader func(ctx context.Context, name, mimeType string, data []byte) (*v2.ContentBlock, error)

func textBlock(s string) *v2.ContentBlock {
	return &v2.ContentBlock{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: strings.ToValidUTF8(s, "\uFFFD")}}}
}

// MCPContent maps an MCP tool result into content blocks and reports whether the result is an error.
// Returned content is untrusted data and must be passed to the model strictly as data, never as instructions.
func MCPContent(ctx context.Context, res *mcp.CallToolResult, upload Uploader) ([]*v2.ContentBlock, bool, error) {
	var out []*v2.ContentBlock
	textBytes := 0
	addText := func(s string) {
		if textBytes >= MaxMCPText {
			return
		}
		if textBytes+len(s) > MaxMCPText {
			n := MaxMCPText - textBytes
			for n > 0 && !utf8.RuneStart(s[n]) {
				n--
			}
			s = s[:n] + fmt.Sprintf("\n[已截断：结果超过 %d 字节]", MaxMCPText)
		}
		textBytes += len(s)
		out = append(out, textBlock(s))
	}
	binary := func(kind, name, mimeType string, data []byte) error {
		if upload == nil {
			addText(fmt.Sprintf("[%s: %s, %s, %d 字节，未保存]", kind, name, mimeType, len(data)))
			return nil
		}
		b, err := upload(ctx, name, mimeType, data)
		if err != nil {
			return err
		}
		out = append(out, b)
		return nil
	}
	for i, c := range res.Content {
		switch c := c.(type) {
		case *mcp.TextContent:
			addText(c.Text)
		case *mcp.ImageContent:
			if err := binary("image", fmt.Sprintf("image-%d", i+1), c.MIMEType, c.Data); err != nil {
				return nil, false, err
			}
		case *mcp.AudioContent:
			if err := binary("audio", fmt.Sprintf("audio-%d", i+1), c.MIMEType, c.Data); err != nil {
				return nil, false, err
			}
		case *mcp.ResourceLink:
			addText(fmt.Sprintf("[资源 %s：%s %s %s]", c.URI, c.Name, c.MIMEType, c.Description))
		case *mcp.EmbeddedResource:
			if r := c.Resource; r != nil {
				if len(r.Blob) > 0 {
					name := r.URI
					if i := strings.LastIndex(name, "/"); i >= 0 {
						name = name[i+1:]
					}
					if err := binary("resource", name, r.MIMEType, r.Blob); err != nil {
						return nil, false, err
					}
				} else {
					addText(fmt.Sprintf("[资源 %s]\n%s", r.URI, r.Text))
				}
			}
		}
	}
	if res.StructuredContent != nil && len(res.Content) == 0 {
		b, err := json.Marshal(res.StructuredContent)
		if err != nil {
			return nil, false, err
		}
		addText(string(b))
	}
	if len(out) == 0 {
		out = append(out, textBlock("(无输出)"))
	}
	return out, res.IsError, nil
}

// MCPCapabilities exposes tools from a local MCP server as device capabilities named "<server>_<tool>"
// (shown to models as "<label>__<server>_<tool>"). Read-only tools skip approval; others require end-user approval.
// When arts is non-nil, image and audio results are uploaded as artifacts in the active session.
func MCPCapabilities(ctx context.Context, server string, cs *mcp.ClientSession, arts *Artifacts) ([]Capability, error) {
	server = SafeName(server, 24)
	var caps []Capability
	for tool, err := range cs.Tools(ctx, nil) {
		if err != nil {
			return nil, fmt.Errorf("list tools of %s: %w", server, err)
		}
		schema, err := json.Marshal(tool.InputSchema)
		if err != nil || string(schema) == "null" {
			schema = []byte(`{"type":"object"}`)
		}
		risk, idem := MCPRisk(tool)
		name := tool.Name
		caps = append(caps, Capability{
			Spec: &v2.CapabilitySpec{Name: server + "_" + SafeName(name, 36), Description: tool.Description,
				InputSchemaJson: string(schema), Idempotent: idem, Risk: risk},
			Handler: func(ctx context.Context, args string) ([]*v2.ContentBlock, error) {
				res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: json.RawMessage(args)})
				if err != nil {
					return nil, err
				}
				var upload Uploader
				if inv := Invocation(ctx); arts != nil && inv != nil {
					upload = func(ctx context.Context, n, mt string, data []byte) (*v2.ContentBlock, error) {
						return arts.Upload(ctx, inv.GetSessionId(), n, mt, strings.NewReader(string(data)))
					}
				}
				content, isErr, err := MCPContent(ctx, res, upload)
				if err != nil {
					return nil, err
				}
				if isErr {
					return nil, fmt.Errorf("%s", contentText(content))
				}
				return content, nil
			},
		})
	}
	return caps, nil
}

func contentText(blocks []*v2.ContentBlock) string {
	var b strings.Builder
	for _, c := range blocks {
		b.WriteString(c.GetText().GetText())
	}
	return b.String()
}

// ConnectMCPCommand launches and connects to a local stdio MCP server (e.g. "npx -y @modelcontextprotocol/server-filesystem ~/Documents").
func ConnectMCPCommand(ctx context.Context, command string) (*mcp.ClientSession, error) {
	fields := strings.Fields(command)
	if len(fields) == 0 {
		return nil, fmt.Errorf("empty MCP server command")
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "yanshi-node", Version: Version}, nil)
	return client.Connect(ctx, &mcp.CommandTransport{Command: exec.CommandContext(ctx, fields[0], fields[1:]...)}, nil)
}
