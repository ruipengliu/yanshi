package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

type captureResults struct {
	mu sync.Mutex
	ch map[string]chan string
}

func (c *captureResults) expect(callID string) chan string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ch == nil {
		c.ch = map[string]chan string{}
	}
	out := make(chan string, 1)
	c.ch[callID] = out
	return out
}

func (c *captureResults) NodeResult(_ context.Context, _, _, callID string, content []*v1.ContentBlock, isErr bool) error {
	c.mu.Lock()
	out := c.ch[callID]
	c.mu.Unlock()
	if out != nil {
		text := ""
		if len(content) > 0 {
			text = content[0].GetText().GetText()
		}
		if isErr {
			text = "ERR:" + text
		}
		select {
		case out <- text:
		default:
		}
	}
	return nil
}

type syncBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestPolyglotDeviceNodes 验证 TypeScript NodeClient 与 Python NodeClient 均可经真实网关 /v1/connect
// 完成二进制 proto3 握手、能力注册、在线节点发现与真实 InvokeResult 往返。
func TestPolyglotDeviceNodes(t *testing.T) {
	if os.Getenv("YANSHI_TEST_NODE") == "" {
		t.Skip("YANSHI_TEST_NODE not set")
	}
	t.Parallel()

	webIndex, err := filepath.Abs("../../../sdk/web/dist/src/index.js")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(webIndex); err != nil {
		t.Fatalf("build the web SDK first (cd sdk/web && pnpm test): %v", err)
	}
	pySrc, err := filepath.Abs("../../../sdk/python/src")
	if err != nil {
		t.Fatal(err)
	}

	clk := clock.Real{}
	st := wiring.Memory(clk)
	k := wiring.New(st, wiring.Options{
		Clock:   clk,
		Targets: e2eTargets(t),
		Blobs:   artifact.NewMemBlobs(),
		Security: wiring.SecurityOptions{
			Auth:             verifier,
			NodeAuth:         node.TokenAuth{Verifier: verifier},
			OutboxTokens:     testOutboxCodec(t),
			SessionKeySecret: []byte("yanshi-e2e-polyglot-node-secret"),
		},
	})
	captured := &captureResults{}
	k.Hub.Results = captured

	srv := httptest.NewServer(gateway.New(k, gateway.Options{}).Handler())
	t.Cleanup(srv.Close)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/connect"
	token := mustSign("u")

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	// 1. 启动 TypeScript NodeClient
	tsScript := `
import { NodeClient, Risk } from ` + strconvQuote(webIndex) + `;
const agent = new NodeClient({
  url: process.env.YANSHI_URL,
  nodeId: "ts-e2e-node",
  token: process.env.YANSHI_TOKEN,
  label: "ts-laptop",
  onError: (e) => console.error("TS_ERR:", e),
  capabilities: [{
    name: "ts_ping",
    description: "TypeScript echo capability",
    idempotent: true,
    risk: Risk.LOW,
    handler: (params) => "ts-ok:" + params,
  }],
});
agent.start();
await agent.waitConnected();
await new Promise((r) => setTimeout(r, 20000));
agent.close();
`
	tsOut := &syncBuf{}
	tsCmd := exec.CommandContext(ctx, "node", "--input-type=module", "-e", tsScript)
	tsCmd.Env = append(os.Environ(), "YANSHI_URL="+wsURL, "YANSHI_TOKEN="+token)
	tsCmd.Stdout = tsOut
	tsCmd.Stderr = tsOut
	if err := tsCmd.Start(); err != nil {
		t.Fatalf("start ts node: %v", err)
	}
	defer func() { _ = tsCmd.Process.Kill(); _ = tsCmd.Wait() }()

	// 2. 启动 Python NodeClient（纯 stdlib asyncio WebSocket + proto3 二进制编码，无需任何第三方包）
	pyScript := `
import asyncio, os
from yanshi import NodeClient

async def main():
    node = NodeClient(
        url=os.environ["YANSHI_URL"],
        node_id="py-e2e-node",
        token=os.environ["YANSHI_TOKEN"],
        label="py-workstation",
        on_error=lambda e: print("PY_ERR:", repr(e), flush=True),
    )
    @node.capability("py_ping", description="Python echo capability", idempotent=True)
    async def py_ping(params_json: str) -> str:
        return "py-ok:" + params_json

    node.start()
    await node.wait_connected(timeout=15.0)
    await asyncio.sleep(20.0)
    await node.close()

asyncio.run(main())
`
	pyOut := &syncBuf{}
	pyCmd := exec.CommandContext(ctx, "python3", "-c", pyScript)
	pyCmd.Env = append(os.Environ(), "PYTHONPATH="+pySrc, "YANSHI_URL="+wsURL, "YANSHI_TOKEN="+token)
	pyCmd.Stdout = pyOut
	pyCmd.Stderr = pyOut
	if err := pyCmd.Start(); err != nil {
		t.Fatalf("start python node: %v", err)
	}
	defer func() { _ = pyCmd.Process.Kill(); _ = pyCmd.Wait() }()

	// 3. 轮询 GET /v1/nodes，验证两个异构节点均上线并暴露预期能力
	waitNodesOnline := func(wantIDs ...string) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		var lastStatus int
		var lastBody string
		for time.Now().Before(deadline) {
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/nodes", nil)
			req.Header.Set("Authorization", "Bearer "+token)
			resp, err := srv.Client().Do(req)
			if err == nil {
				lastStatus = resp.StatusCode
				var raw bytes.Buffer
				_, _ = raw.ReadFrom(resp.Body)
				_ = resp.Body.Close()
				lastBody = raw.String()
				var body struct {
					Nodes []struct {
						NodeID       string   `json:"nodeId"`
						Online       bool     `json:"online"`
						Capabilities []string `json:"capabilities"`
					} `json:"nodes"`
				}
				_ = json.Unmarshal(raw.Bytes(), &body)
				seen := map[string]bool{}
				for _, n := range body.Nodes {
					if n.Online && len(n.Capabilities) > 0 {
						seen[n.NodeID] = true
					}
				}
				allOK := true
				for _, id := range wantIDs {
					if !seen[id] {
						allOK = false
						break
					}
				}
				if allOK {
					return
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for nodes %v (last status=%d body=%s)\nTS output:\n%s\nPY output:\n%s",
			wantIDs, lastStatus, lastBody, tsOut.String(), pyOut.String())
	}
	waitNodesOnline("ts-e2e-node", "py-e2e-node")

	// 4. 通过真实内核 Hub 向 TS 与 Python 节点下发 DispatchInvoke 并验证 InvokeResult 往返
	for _, tc := range []struct {
		nodeID string
		cap    string
		params string
		want   string
	}{
		{"ts-e2e-node", "ts_ping", `{"n":1}`, `ts-ok:{"n":1}`},
		{"py-e2e-node", "py_ping", `{"n":2}`, `py-ok:{"n":2}`},
	} {
		callID := "poly-" + tc.nodeID
		gotCh := captured.expect(callID)
		inv := &v1.DispatchInvoke{
			CallId:     callID,
			SessionId:  "sess-poly",
			ExecId:     "exec-poly",
			Capability: tc.cap,
			ParamsJson: []byte(tc.params),
		}
		if err := k.Hub.Dispatch(ctx, "u", tc.nodeID, inv); err != nil {
			t.Fatalf("dispatch to %s: %v", tc.nodeID, err)
		}
		select {
		case got := <-gotCh:
			if got != tc.want {
				t.Fatalf("%s invoke result = %q, want %q", tc.nodeID, got, tc.want)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("timed out waiting for InvokeResult from %s\nTS output:\n%s\nPY output:\n%s", tc.nodeID, tsOut.String(), pyOut.String())
		}
	}
}

func strconvQuote(s string) string {
	return `"` + strings.ReplaceAll(strings.ReplaceAll(s, `\`, `\\`), `"`, `\"`) + `"`
}
