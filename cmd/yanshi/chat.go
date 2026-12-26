package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

type client struct {
	base  string
	token nodesdk.TokenSource
	mu    sync.Mutex
	// active 是最近一个未结束的 Execution，用于 /stop。
	active string
	// approvals 是待审批的效果 ID，按到达顺序。
	approvals []string
}

func (c *client) authorize(req *http.Request) error {
	if c.token == nil {
		return nil
	}
	t, err := c.token(req.Context())
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+t)
	return nil
}

func (c *client) post(path string, body any, out any) error {
	b, _ := json.Marshal(body)
	req, err := http.NewRequest(http.MethodPost, c.base+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if err := c.authorize(req); err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("%s: %s %s", path, resp.Status, bytes.TrimSpace(msg))
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

func chat(args []string) error {
	fs := flag.NewFlagSet("chat", flag.ExitOnError)
	server := fs.String("server", "http://127.0.0.1:8080", "yanshi 服务地址")
	targetID := fs.String("target", "assistant", "Execution Target ID")
	targetVersion := fs.String("target-version", "", "Execution Target 版本（为空取默认版本）")
	user := fs.String("user", "dev", "终端用户 ID")
	bl := fs.String("business-line", "dev", "业务线")
	tf := cli.AddTokenFlags(fs)
	_ = fs.Parse(args)

	token, businessLine, err := tf.Source(*bl, *user)
	if err != nil {
		return err
	}
	c := &client{base: strings.TrimRight(*server, "/"), token: token}
	var created struct {
		SessionID string `json:"session_id"`
	}
	createReq := map[string]string{"business_line": businessLine, "end_user": *user, "target_id": *targetID}
	if *targetVersion != "" {
		createReq["target_version"] = *targetVersion
	}
	if err := c.post("/v2/sessions", createReq, &created); err != nil {
		return err
	}
	sid := created.SessionID
	fmt.Printf("session %s · 直接输入即可对话；运行中输入会作为插话；/stop 中断；/approve、/deny 审批；/upload <文件> [说明] 上传；Ctrl-D 退出\n", sid)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.follow(ctx, sid)

	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		line := strings.TrimSpace(in.Text())
		switch {
		case line == "":
		case line == "/stop":
			c.mu.Lock()
			execID := c.active
			c.mu.Unlock()
			if execID == "" {
				fmt.Println("[没有进行中的执行]")
				continue
			}
			if err := c.post("/v2/sessions/"+sid+"/executions/"+execID+"/interrupt", struct{}{}, nil); err != nil {
				fmt.Println("[中断失败]", err)
			}
		case strings.HasPrefix(line, "/upload "):
			path, note, _ := strings.Cut(strings.TrimSpace(strings.TrimPrefix(line, "/upload ")), " ")
			block, err := c.upload(sid, path)
			if err != nil {
				fmt.Println("[上传失败]", err)
				continue
			}
			if note == "" {
				note = "我上传了一个文件。"
			}
			content := []json.RawMessage{json.RawMessage(mustProtoJSON(block))}
			var res struct {
				ExecID string `json:"exec_id"`
			}
			if err := c.post("/v2/sessions/"+sid+"/inputs", map[string]any{"text": note, "content": content}, &res); err != nil {
				fmt.Println("[发送失败]", err)
				continue
			}
			c.mu.Lock()
			c.active = res.ExecID
			c.mu.Unlock()
		case line == "/approve" || line == "/deny":
			c.mu.Lock()
			var effectID string
			if len(c.approvals) > 0 {
				effectID, c.approvals = c.approvals[0], c.approvals[1:]
			}
			c.mu.Unlock()
			if effectID == "" {
				fmt.Println("[没有待审批的效果]")
				continue
			}
			body := map[string]any{"approve": line == "/approve", "by": "chat"}
			if err := c.post("/v2/sessions/"+sid+"/approvals/"+effectID, body, nil); err != nil {
				fmt.Println("[审批失败]", err)
			}
		default:
			var res struct {
				ExecID  string `json:"exec_id"`
				Steered bool   `json:"steered"`
			}
			if err := c.post("/v2/sessions/"+sid+"/inputs", map[string]string{"text": line}, &res); err != nil {
				fmt.Println("[发送失败]", err)
				continue
			}
			c.mu.Lock()
			c.active = res.ExecID
			c.mu.Unlock()
		}
	}
	return in.Err()
}

func (c *client) follow(ctx context.Context, sid string) {
	var last string
	for ctx.Err() == nil {
		if err := c.followOnce(ctx, sid, &last); err != nil && ctx.Err() == nil {
			fmt.Println("[订阅中断，重连]", err)
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
}

func (c *client) followOnce(ctx context.Context, sid string, last *string) error {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/v2/sessions/"+sid+"/stream", nil)
	if *last != "" {
		req.Header.Set("Last-Event-ID", *last)
	}
	if err := c.authorize(req); err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("stream: %s", resp.Status)
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	var kind string
	for sc.Scan() {
		line := sc.Text()
		if id, ok := strings.CutPrefix(line, "id: "); ok {
			*last = id
			continue
		}
		if k, ok := strings.CutPrefix(line, "event: "); ok {
			kind = k
			continue
		}
		data, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}
		switch kind {
		case "delta":
			var d struct {
				Text string `json:"text"`
			}
			_ = json.Unmarshal([]byte(data), &d)
			fmt.Print(d.Text)
		case "event":
			e := &v2.Event{}
			if protojson.Unmarshal([]byte(data), e) == nil {
				c.render(e)
			}
		}
	}
	return sc.Err()
}

func (c *client) render(e *v2.Event) {
	switch p := e.GetPayload().(type) {
	case *v2.Event_OutputDelivered:
		if text := p.OutputDelivered.GetSpeechText(); text != "" {
			fmt.Printf("\n%s\n", text)
		} else {
			fmt.Printf("\n[输出 %s]\n", p.OutputDelivered.GetEffectId())
		}
	case *v2.Event_OutputBlocked:
		fmt.Printf("\n[输出被拦截 %s] %s\n", p.OutputBlocked.GetEffectId(), p.OutputBlocked.GetReason())
	case *v2.Event_EffectDispatched:
		fmt.Printf("[已派发效果 %s (%s)]\n", p.EffectDispatched.GetEffectId(), p.EffectDispatched.GetAdapterId())
	case *v2.Event_EffectEvidenceRecorded:
		fmt.Printf("[效果证据 %s: %s]\n", p.EffectEvidenceRecorded.GetEffectId(), p.EffectEvidenceRecorded.GetOutcomeKnowledge().String())
	case *v2.Event_ApprovalRequested:
		c.mu.Lock()
		c.approvals = append(c.approvals, p.ApprovalRequested.GetEffectId())
		c.mu.Unlock()
		fmt.Printf("[需要审批 %s] %s —— 输入 /approve 或 /deny\n", p.ApprovalRequested.GetEffectId(), p.ApprovalRequested.GetSummary())
	case *v2.Event_ApprovalDecided:
		c.mu.Lock()
		for i, id := range c.approvals {
			if id == p.ApprovalDecided.GetEffectId() {
				c.approvals = append(c.approvals[:i], c.approvals[i+1:]...)
				break
			}
		}
		c.mu.Unlock()
	case *v2.Event_ExecutionSuspended:
		fmt.Println("[等待中：审批、定时或外部证据]")
	case *v2.Event_ProposalAccepted:
		kind := p.ProposalAccepted.GetControlKind()
		if kind == v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE || kind == v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL {
			if kind == v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL {
				fmt.Println("\n[执行失败]")
			}
			c.mu.Lock()
			if c.active == p.ProposalAccepted.GetExecId() {
				c.active = ""
			}
			c.mu.Unlock()
		}
	case *v2.Event_ExecutionInterrupted:
		c.mu.Lock()
		if c.active == p.ExecutionInterrupted.GetExecId() {
			c.active = ""
		}
		c.mu.Unlock()
		fmt.Println("\n[已中断]")
	}
}

func (c *client) upload(sid, path string) (*v2.ContentBlock, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	a := &nodesdk.Artifacts{BaseURL: c.base, TokenSource: c.token}
	return a.Upload(context.Background(), sid, filepath.Base(path), "", f)
}

func mustProtoJSON(b *v2.ContentBlock) []byte {
	out, err := protojson.Marshal(b)
	if err != nil {
		panic(err)
	}
	return out
}
