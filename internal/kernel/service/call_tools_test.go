package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func callToolsKernel(t *testing.T, mod moderation.Moderator) *wiring.Kernel {
	t.Helper()
	clk := clock.Real{}
	reg, err := target.NewRegistry(&target.Target{
		BusinessLine: "bl", ID: "agent", Version: "1", Default: true,
		Decider: target.DeciderEndpoint{URL: "http://127.0.0.1:1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	k := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock:    clk,
		Targets:  reg,
		Security: wiring.SecurityOptions{Moderator: mod},
	})
	k.Service.RecoverCallTools = func(ctx context.Context, st *session.State, streamID string) (bool, error) {
		rows, err := eventlog.ReadAll(ctx, k.Stores.Log, st.SessionID, 0)
		if err != nil {
			return false, err
		}
		changed := false
		for _, e := range rows {
			req := e.GetStreamToolRequested()
			if req == nil || (streamID != "" && req.GetStreamId() != streamID) {
				continue
			}
			var args struct {
				Task string `json:"task"`
			}
			if err := json.Unmarshal(req.GetParams(), &args); err != nil || args.Task == "" {
				res, err := k.Service.RejectCallTool(ctx, st.SessionID, e, v2.StreamToolDisposition_STREAM_TOOL_DISPOSITION_INVALID_PARAMS)
				if err != nil {
					return changed, err
				}
				if !res.Duplicate {
					changed = true
				}
				continue
			}
			res, err := k.Service.SubmitCallTool(ctx, st.SessionID, e, args.Task)
			if err != nil {
				return changed, err
			}
			if !res.Duplicate {
				changed = true
			}
		}
		return changed, nil
	}
	return k
}

func TestCallToolFactDedupAndSameNameFence(t *testing.T) {
	ctx := t.Context()
	core := callToolsKernel(t, nil)
	svc := core.Service
	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "agent"})
	if err != nil {
		t.Fatal(err)
	}
	req := service.StartCallRequest{SessionID: sid, CallID: "same", DeviceID: "phone"}
	old, err := svc.StartCall(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	f := &v2.StreamToolRequested{StreamId: old.MeterID, Generation: 1, ProviderToolCallId: "one",
		ToolName: "run_task", Params: []byte(`{"task":"旧任务"}`)}
	for range 2 {
		if err := svc.RecordCallToolRequest(ctx, sid, f); err != nil {
			t.Fatal(err)
		}
	}
	f.Params = []byte(`{"task":"异参"}`)
	if err := svc.RecordCallToolRequest(ctx, sid, f); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("同键异参错误 = %v", err)
	}
	rows, err := eventlog.ReadAll(ctx, core.Stores.Log, sid, old.State.Seq)
	if err != nil || len(rows) != 1 || rows[0].GetStreamToolRequested().GetProvenance() != v2.Provenance_PROVENANCE_MODEL_RELAY {
		t.Fatalf("去重后的日志 = %v，错误 = %v", rows, err)
	}
	if err := svc.EndCallStream(ctx, sid, req.CallID, old.MeterID, service.CallEndHangup, true); err != nil {
		t.Fatal(err)
	}
	reopened, err := svc.StartCall(ctx, req)
	if err != nil || reopened.MeterID == old.MeterID {
		t.Fatalf("同名重开 = %+v，错误 = %v", reopened, err)
	}
	if _, err := svc.SubmitCallTool(ctx, sid, rows[0], "旧任务"); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("旧流的事实不应提交到同名新流，错误 = %v", err)
	}
	if err := svc.RecordCallToolRequest(ctx, sid, f); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("旧流回调不应写入同名新流，错误 = %v", err)
	}
	f.StreamId = reopened.MeterID
	if err := svc.RecordCallToolRequest(ctx, sid, f); err != nil {
		t.Fatal(err)
	}
	rows, err = eventlog.ReadAll(ctx, core.Stores.Log, sid, reopened.State.Seq)
	if err != nil || len(rows) != 1 || rows[0].GetStreamToolRequested().GetStreamId() != reopened.MeterID {
		t.Fatalf("新实例日志 = %v，错误 = %v", rows, err)
	}
}

func TestCallReplacementRecoversCommittedTool(t *testing.T) {
	ctx := t.Context()
	core := callToolsKernel(t, nil)
	svc := core.Service
	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "agent"})
	if err != nil {
		t.Fatal(err)
	}
	old, err := svc.StartCall(ctx, service.StartCallRequest{SessionID: sid, CallID: "old"})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.RecordCallToolRequest(ctx, sid, &v2.StreamToolRequested{StreamId: old.MeterID, Generation: 1,
		ProviderToolCallId: "tool", ToolName: "run_task", Params: []byte(`{"task":"检查任务"}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.StartCall(ctx, service.StartCallRequest{SessionID: sid, CallID: "new"}); err != nil {
		t.Fatal(err)
	}
	rows, err := eventlog.ReadAll(ctx, core.Stores.Log, sid, old.State.Seq)
	if err != nil {
		t.Fatal(err)
	}
	var accepted, ended uint64
	for _, e := range rows {
		if in := e.GetInputAccepted(); in != nil && !in.GetSteered() && in.GetFromCall() == "old" && e.GetEnvelope().GetCausalEventId() == rows[0].GetId() {
			accepted = e.GetSeq()
		}
		if end := e.GetCallEnded(); end.GetCallId() == "old" && end.GetReason() == service.CallEndReplaced {
			ended = e.GetSeq()
		}
	}
	if accepted == 0 || accepted >= ended {
		t.Fatalf("通话替换前未接受已提交事实：accepted=%d ended=%d", accepted, ended)
	}
}

type callInputModerator struct{ checks int }

func (m *callInputModerator) Check(_ context.Context, req moderation.Request) (moderation.Verdict, error) {
	if req.Stage == moderation.Input {
		m.checks++
		return moderation.Verdict{Block: true}, nil
	}
	return moderation.Verdict{}, nil
}

func TestCallToolTerminalRejectionIsDurable(t *testing.T) {
	for _, tc := range []struct {
		name, params string
		disposition  v2.StreamToolDisposition
		wantChecks   int
	}{
		{"审核拒绝", `{"task":"检查任务"}`, v2.StreamToolDisposition_STREAM_TOOL_DISPOSITION_REJECTED_BY_MODERATION, 1},
		{"无效参数", `{}`, v2.StreamToolDisposition_STREAM_TOOL_DISPOSITION_INVALID_PARAMS, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			mod := &callInputModerator{}
			core := callToolsKernel(t, mod)
			svc := core.Service
			sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "agent"})
			if err != nil {
				t.Fatal(err)
			}
			start, err := svc.StartCall(ctx, service.StartCallRequest{SessionID: sid, CallID: "call"})
			if err != nil {
				t.Fatal(err)
			}
			if err := svc.RecordCallToolRequest(ctx, sid, &v2.StreamToolRequested{StreamId: start.MeterID, Generation: 1,
				ProviderToolCallId: "tool", ToolName: "run_task", Params: []byte(tc.params)}); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				st, err := svc.Load(ctx, sid)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := svc.RecoverCallTools(ctx, st, start.MeterID); err != nil {
					t.Fatal(err)
				}
			}
			rows, err := eventlog.ReadAll(ctx, core.Stores.Log, sid, start.State.Seq)
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 2 {
				t.Fatalf("预期请求和唯一终态回执，实际 %d 条事件", len(rows))
			}
			req, ack := rows[0].GetStreamToolRequested(), rows[1].GetStreamToolSettled()
			if ack.GetDisposition() != tc.disposition || ack.GetStreamId() != req.GetStreamId() ||
				ack.GetGeneration() != req.GetGeneration() || ack.GetProviderToolCallId() != req.GetProviderToolCallId() ||
				rows[1].GetEnvelope().GetCausalEventId() != rows[0].GetId() {
				t.Fatalf("终态回执未绑定请求：%v", ack)
			}
			receipt := rows[1].ProtoReflect()
			if field := receipt.WhichOneof(receipt.Descriptor().Oneofs().ByName("payload")); field.Number() != 33 {
				t.Fatalf("专用回执应使用 Event 字段 33，实际 = %d", field.Number())
			}
			if feed.Public(rows[1]) != nil {
				t.Fatal("端侧 feed 公开了工具回执")
			}
			result, err := svc.SubmitCallTool(ctx, sid, rows[0], "再次提交")
			if err != nil || result == nil || !result.Duplicate || result.CallToolRejection != tc.disposition || mod.checks != tc.wantChecks {
				t.Fatalf("重用了错误的结果：result=%+v err=%v 审核次数=%d", result, err, mod.checks)
			}
		})
	}
}

type callToolModeratorFunc func(context.Context, moderation.Request) (moderation.Verdict, error)

func (f callToolModeratorFunc) Check(ctx context.Context, req moderation.Request) (moderation.Verdict, error) {
	return f(ctx, req)
}

func TestCallToolFactAuditBeforeAppend(t *testing.T) {
	for _, tc := range []struct {
		name     string
		auditErr error
		want     error
	}{
		{"拒绝", nil, moderation.ErrRejected},
		{"故障", errors.New("offline"), moderation.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			svc, sid := callService(t)
			start, err := svc.StartCall(ctx, service.StartCallRequest{SessionID: sid, CallID: "call"})
			if err != nil {
				t.Fatal(err)
			}
			svc.Moderator = callToolModeratorFunc(func(context.Context, moderation.Request) (moderation.Verdict, error) {
				return moderation.Verdict{Block: true}, tc.auditErr
			})
			err = svc.RecordCallToolRequest(ctx, sid, &v2.StreamToolRequested{StreamId: start.MeterID, Generation: 1,
				ProviderToolCallId: "tool", ToolName: "run_task", Params: []byte(`{"task":"检查任务"}`)})
			if !errors.Is(err, tc.want) {
				t.Fatalf("写前审核 = %v，预期 %v", err, tc.want)
			}
			st, err := svc.Load(ctx, sid)
			if err != nil || st.Seq != start.State.Seq || st.HasCallToolRequests() {
				t.Fatalf("审核失败后仍有事实，错误 = %v", err)
			}
		})
	}
}

func TestCallToolFactConcurrentAppend(t *testing.T) {
	for _, different := range []bool{false, true} {
		name := "同参"
		if different {
			name = "异参"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			svc, sid := callService(t)
			start, err := svc.StartCall(ctx, service.StartCallRequest{SessionID: sid, CallID: "call"})
			if err != nil {
				t.Fatal(err)
			}
			arrived, release := make(chan struct{}, 2), make(chan struct{})
			svc.Moderator = callToolModeratorFunc(func(ctx context.Context, _ moderation.Request) (moderation.Verdict, error) {
				arrived <- struct{}{}
				select {
				case <-ctx.Done():
					return moderation.Verdict{}, ctx.Err()
				case <-release:
					return moderation.Verdict{}, nil
				}
			})
			params := []string{`{"task":"第一条"}`, `{"task":"第一条"}`}
			if different {
				params[1] = `{"task":"第二条"}`
			}
			done := make(chan error, 2)
			for _, text := range params {
				go func() {
					done <- svc.RecordCallToolRequest(ctx, sid, &v2.StreamToolRequested{StreamId: start.MeterID,
						Generation: 1, ProviderToolCallId: "tool", ToolName: "run_task", Params: []byte(text)})
				}()
			}
			for range 2 {
				select {
				case <-arrived:
				case <-ctx.Done():
					t.Fatal("两个写入未同时进入审核")
				}
			}
			close(release)
			var conflicts int
			for range 2 {
				if err := <-done; errors.Is(err, service.ErrConflict) {
					conflicts++
				} else if err != nil {
					t.Fatal(err)
				}
			}
			rows, err := eventlog.ReadAll(ctx, svc.Store.Log, sid, start.State.Seq)
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 1 || rows[0].GetStreamToolRequested() == nil || (conflicts == 1) != different {
				t.Fatalf("并发追加 %d 条，冲突 %d 次", len(rows), conflicts)
			}
			env := rows[0].GetEnvelope()
			if env.GetBusinessLine() != "bl" || env.GetEndUser() != "u" || env.GetProvenance() != v2.Provenance_PROVENANCE_MODEL_RELAY {
				t.Fatalf("工具请求信封缺少身份或来源：%v", env)
			}
		})
	}
}
