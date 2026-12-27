package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

type chatSession struct {
	gateway *kernel.Client
	sid     string
	out     io.Writer

	mu     sync.Mutex
	active string
	// 终端一次只发送一条命令。在 HTTP 应答前，订阅可能已处理这一输入甚至执行终态。
	awaitingInput string
	approvals     []string
}

func chat(args []string) error {
	fs := flag.NewFlagSet("chat", flag.ContinueOnError)
	server := fs.String("server", "http://127.0.0.1:8080", "yanshi 服务地址")
	targetID := fs.String("target", "assistant", "Execution Target ID")
	targetVersion := fs.String("target-version", "", "Execution Target 版本（为空取默认版本）")
	user := fs.String("user", "dev", "终端用户 ID")
	bl := fs.String("business-line", "dev", "业务线")
	timeout := fs.Duration("request-timeout", 2*time.Minute, "创建会话或单条命令的请求上限，不含订阅")
	tf := cli.AddTokenFlags(fs)
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	if *timeout <= 0 {
		return errors.New("request timeout must be positive")
	}

	token, businessLine, err := tf.Source(*bl, *user)
	if err != nil {
		return err
	}
	c := &chatSession{gateway: &kernel.Client{BaseURL: *server, TokenSource: token}, out: os.Stdout}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	open, stop := context.WithTimeout(ctx, *timeout)
	c.sid, err = c.gateway.CreateSession(open, kernel.CreateSessionRequest{
		BusinessLine: businessLine, EndUser: *user, TargetID: *targetID, TargetVersion: *targetVersion,
		IdempotencyKey: nodesdk.NewInputID(),
	})
	stop()
	if err != nil {
		return err
	}
	fmt.Printf("session %s · 直接输入即可对话；运行中输入会作为插话；/stop 中断；/approve <效果号>、/deny <效果号> 审批；/upload <文件> [说明] 上传；Ctrl-D 退出\n", c.sid)

	done := make(chan struct{})
	go func() { defer close(done); c.follow(ctx) }()
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		line := strings.TrimSpace(in.Text())
		if line == "" {
			continue
		}
		select {
		case <-done:
			return errors.New("会话订阅已结束")
		default:
		}
		cmd, stop := context.WithTimeout(ctx, *timeout)
		err := c.command(cmd, line)
		stop()
		if err != nil {
			fmt.Println("[请求未确认]", err)
		}
	}
	cancel()
	<-done
	return in.Err()
}

func (c *chatSession) command(ctx context.Context, line string) error {
	op, arg, _ := strings.Cut(line, " ")
	switch op {
	case "/stop":
		if arg != "" {
			return errors.New("用法为 /stop")
		}
		c.mu.Lock()
		id := c.active
		c.mu.Unlock()
		if id == "" {
			return errors.New("没有进行中的执行")
		}
		return c.gateway.InterruptExecution(ctx, c.sid, id)
	case "/approve", "/deny":
		// 用户输入期间订阅仍可移除上一个请求。审批始终绑定明确展示的效果号。
		id := strings.TrimSpace(arg)
		c.mu.Lock()
		pending := id != "" && slices.Contains(c.approvals, id)
		c.mu.Unlock()
		if !pending {
			return errors.New("请指定仍待审批的效果号")
		}
		if err := c.gateway.DecideApproval(ctx, c.sid, id, op == "/approve"); err != nil {
			return err
		}
		c.removeApproval(id)
		return nil
	}
	req := kernel.SubmitInputRequest{Text: line, InputID: nodesdk.NewInputID()}
	if rest, ok := strings.CutPrefix(line, "/upload "); ok {
		path, note, _ := strings.Cut(strings.TrimSpace(rest), " ")
		f, err := os.Open(path)
		if err != nil {
			return errors.New("无法打开上传文件，请检查路径和读取权限")
		}
		defer func() { _ = f.Close() }()
		if info, err := f.Stat(); err != nil || !info.Mode().IsRegular() {
			return errors.New("只能上传可读的普通文件")
		}
		block, err := c.gateway.UploadArtifact(ctx, c.sid, filepath.Base(path), "", f)
		if err != nil {
			return err
		}
		if note == "" {
			note = "我上传了一个文件。"
		}
		req.Text, req.Content = note, []*v2.ContentBlock{block}
	}
	c.mu.Lock()
	c.awaitingInput = req.InputID
	c.mu.Unlock()
	reply, err := c.gateway.SubmitInput(ctx, c.sid, req)
	c.mu.Lock()
	if c.awaitingInput == req.InputID && err == nil {
		c.active = reply.ExecID
	}
	c.awaitingInput = ""
	c.mu.Unlock()
	return err
}

func (c *chatSession) removeApproval(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if i := slices.Index(c.approvals, id); i >= 0 {
		c.approvals = slices.Delete(c.approvals, i, i+1)
	}
}

func (c *chatSession) follow(ctx context.Context) {
	var last uint64
	h := kernel.StreamHandler{
		Event: c.render,
		Delta: func(d *v2.LiveDelta) error {
			if d.GetText() == "" {
				return nil
			}
			if d.GetChunkSeq() <= 1 || d.GetSnapshot() {
				if _, err := fmt.Fprint(c.out, "\n[草稿] "); err != nil {
					return err
				}
			}
			_, err := fmt.Fprint(c.out, d.GetText())
			return err
		},
		Cancelled: func(*v2.StreamCancelled) error {
			_, err := fmt.Fprintln(c.out, "\n[草稿已取消]")
			return err
		},
	}
	for ctx.Err() == nil {
		next, err := c.gateway.StreamSession(ctx, c.sid, last, h)
		last = next
		if ctx.Err() != nil {
			return
		}
		var status *kernel.StatusError
		if errors.Is(err, kernel.ErrSessionDeleted) || errors.Is(err, kernel.ErrInvalidResponse) ||
			(errors.As(err, &status) && (status.Status == 401 || status.Status == 403 || status.Status == 404)) {
			_, _ = fmt.Fprintln(c.out, "\n[订阅已终止]", err)
			return
		}
		if !errors.Is(err, kernel.ErrTokenExpired) {
			if _, writeErr := fmt.Fprintln(c.out, "\n[订阅中断，重连]", err); writeErr != nil {
				return
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (c *chatSession) render(e *v2.Event) error {
	var message string
	switch p := e.GetPayload().(type) {
	case *v2.Event_InputAccepted:
		c.mu.Lock()
		c.active = p.InputAccepted.GetExecId()
		if c.awaitingInput == p.InputAccepted.GetInputId() {
			c.awaitingInput = ""
		}
		c.mu.Unlock()
	case *v2.Event_ExecutionStarted:
		c.mu.Lock()
		c.active = p.ExecutionStarted.GetExecId()
		c.mu.Unlock()
	case *v2.Event_OutputDelivered:
		var content struct {
			Text string `json:"text"`
		}
		if json.Unmarshal(p.OutputDelivered.GetParamsJson(), &content) == nil && content.Text != "" {
			message = "\n[回复] " + content.Text
		} else {
			message = fmt.Sprintf("\n[输出 %s]", p.OutputDelivered.GetEffectId())
		}
	case *v2.Event_OutputBlocked:
		message = fmt.Sprintf("\n[输出被拦截 %s] %s", p.OutputBlocked.GetEffectId(), p.OutputBlocked.GetReason())
	case *v2.Event_EffectDispatched:
		message = fmt.Sprintf("[已派发效果 %s (%s)]", p.EffectDispatched.GetEffectId(), p.EffectDispatched.GetAdapterId())
	case *v2.Event_EffectEvidenceRecorded:
		message = fmt.Sprintf("[效果证据 %s · %s]", p.EffectEvidenceRecorded.GetEffectId(), p.EffectEvidenceRecorded.GetOutcomeKnowledge())
	case *v2.Event_ApprovalRequested:
		id := p.ApprovalRequested.GetEffectId()
		c.mu.Lock()
		if !slices.Contains(c.approvals, id) {
			c.approvals = append(c.approvals, id)
		}
		c.mu.Unlock()
		message = fmt.Sprintf("[需要审批 %s] %q\n输入 /approve %s 或 /deny %s", id, p.ApprovalRequested.GetSummary(), id, id)
	case *v2.Event_ApprovalDecided:
		c.removeApproval(p.ApprovalDecided.GetEffectId())
	case *v2.Event_ExecutionSuspended:
		message = "[等待审批、定时或外部证据]"
	case *v2.Event_ProposalAccepted:
		switch p.ProposalAccepted.GetControlKind() {
		case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL:
			message = "\n[执行失败]"
			fallthrough
		case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE:
			c.finish(p.ProposalAccepted.GetExecId())
		}
	case *v2.Event_ExecutionInterrupted:
		c.finish(p.ExecutionInterrupted.GetExecId())
		message = "\n[已中断]"
	case *v2.Event_SessionClosed:
		c.mu.Lock()
		c.active, c.awaitingInput, c.approvals = "", "", nil
		c.mu.Unlock()
		message = "[会话已关闭]"
	}
	if message == "" {
		return nil
	}
	_, err := fmt.Fprintln(c.out, message)
	return err
}

func (c *chatSession) finish(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active == id {
		c.active = ""
	}
}
