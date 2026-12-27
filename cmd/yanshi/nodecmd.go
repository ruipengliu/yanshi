package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

// nodeCmd 模拟电脑上的 HostApp：把 root 目录下的文件能力作为 Node 接入。
func nodeCmd(args []string) error {
	fs := flag.NewFlagSet("node", flag.ContinueOnError)
	server := fs.String("server", "ws://127.0.0.1:8080/v2/connect", "网关地址")
	root := fs.String("root", ".", "允许访问的目录")
	label := cli.PrivateString(fs, "label", hostname(), "设备标签")
	user := fs.String("user", "dev", "终端用户 ID")
	bl := fs.String("business-line", "dev", "业务线")
	state := cli.PrivateString(fs, "state", filepath.Join(userConfigDir(), "yanshi", "node"), "节点状态目录（node_id 与调用账本）")
	var mcpServers multiFlag
	fs.Var(&mcpServers, "mcp", "把本机 stdio 型 MCP Server 桥接为设备能力，格式 name=command，可重复")
	tf := cli.AddTokenFlags(fs)
	if err := parseFlags(fs, args); err != nil {
		return err
	}

	token, businessLine, err := tf.Source(*bl, *user)
	if err != nil {
		return err
	}

	absRoot, err := filepath.Abs(*root)
	if err != nil {
		return errors.New("cannot resolve -root")
	}
	nodeID, err := loadNodeID(*state)
	if err != nil {
		return errors.New("cannot load node identity in -state")
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	apiBase, err := nodesdk.APIBaseFromGateway(*server)
	if err != nil {
		return errors.New("invalid -server URL")
	}
	arts := &kernel.Client{BaseURL: apiBase, TokenSource: token}
	shared, err := os.OpenRoot(absRoot)
	if err != nil {
		return errors.New("cannot open shared directory (-root)")
	}
	defer func() { _ = shared.Close() }()
	caps := fileCapabilities(shared, arts)
	upload := func(ctx context.Context, name, mime string, data []byte) (*v2.ContentBlock, error) {
		return arts.UploadArtifact(ctx, nodesdk.Invocation(ctx).GetSessionId(), name, mime, bytes.NewReader(data))
	}
	for i, spec := range mcpServers {
		name, command, ok := strings.Cut(spec, "=")
		if !ok || strings.TrimSpace(name) == "" || strings.TrimSpace(command) == "" {
			return fmt.Errorf("-mcp #%d: want name=command", i+1)
		}
		cs, err := nodesdk.ConnectMCPCommand(context.Background(), command)
		if err != nil {
			return fmt.Errorf("cannot start -mcp server #%d", i+1)
		}
		defer func() { _ = cs.Close() }()
		mcpCaps, err := nodesdk.MCPCapabilities(context.Background(), name, cs, upload)
		if err != nil {
			return fmt.Errorf("cannot list capabilities of -mcp server #%d", i+1)
		}
		fmt.Printf("已桥接本机 MCP Server %s：%d 个工具\n", name, len(mcpCaps))
		caps = append(caps, mcpCaps...)
	}
	exec := nodesdk.NewExecutor(nodesdk.FileLedger{Dir: filepath.Join(*state, "ledger")}, caps...)
	c := nodesdk.NewClient(nodesdk.Config{
		URL: *server, NodeID: nodeID, TokenSource: token, BusinessLine: businessLine, EndUser: *user, Label: *label,
		Kind: "desktop", HostApp: "yanshi-node-demo", Executor: exec, Logger: logger,
		OnConnected: func(l string) { fmt.Printf("已上线：标签 %s，开放目录 %s\n", l, absRoot) },
	})
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := c.Run(ctx); !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

func hostname() string {
	h, _ := os.Hostname()
	if h == "" {
		return "desktop"
	}
	return strings.Split(h, ".")[0]
}

func userConfigDir() string {
	d, err := os.UserConfigDir()
	if err != nil {
		return "."
	}
	return d
}

// loadNodeID 读取或生成持久的 node_id。
func loadNodeID(dir string) (string, error) {
	p := filepath.Join(dir, "node_id")
	if b, err := os.ReadFile(p); err == nil {
		return strings.TrimSpace(string(b)), nil
	}
	var b [12]byte
	_, _ = rand.Read(b[:])
	id := "node_" + hex.EncodeToString(b[:])
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	return id, os.WriteFile(p, []byte(id), 0o600)
}

func textBlocks(s string) []*v2.ContentBlock {
	return []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: s}}}}
}

// multiFlag 收集可重复的字符串参数。
type multiFlag []string

func (m *multiFlag) String() string     { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error { *m = append(*m, v); return nil }
