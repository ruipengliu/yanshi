package e2e

import (
	"context"
	"errors"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

// 模拟网关在请求落盘、在线编排器尚未处理时崩溃。接管实例只装配内核。
func pendingGatewayTools(t *testing.T) (*wiring.Kernel, *session.State) {
	t.Helper()
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	stores := wiring.Memory(clk)
	opts := wiring.Options{Clock: clk, Targets: e2eTargets(t)}
	gw := gateway.New(wiring.New(stores, opts), gateway.Options{})
	svc := gw.Calls.Service
	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "dev"})
	if err != nil {
		t.Fatal(err)
	}
	start, err := svc.StartCall(ctx, service.StartCallRequest{SessionID: sid, CallID: "call", DeviceID: "phone"})
	if err != nil {
		t.Fatal(err)
	}
	for _, request := range []*v2.StreamToolRequested{
		{StreamId: start.MeterID, Generation: 1, ProviderToolCallId: "ok", ToolName: "lookup", Params: []byte(` { "id": 42 } `)},
		{StreamId: start.MeterID, Generation: 1, ProviderToolCallId: "bad", ToolName: "lookup", Params: []byte(`{bad`)},
	} {
		if err := svc.RecordCallToolRequest(ctx, sid, request); err != nil {
			t.Fatal(err)
		}
	}
	gw.Shutdown()
	clk.Advance(presence.TTL)
	k := wiring.New(stores, opts)
	st, err := k.Service.Load(ctx, sid)
	if err != nil || len(st.PendingCallToolRequests(start.MeterID)) != 2 {
		t.Fatalf("接管前应有两条待处理事实，加载错误 %v", err)
	}
	return k, st
}

func TestCallToolRecoveryWithoutGateway(t *testing.T) {
	for _, role := range []string{"worker", "janitor"} {
		t.Run(role, func(t *testing.T) {
			ctx := t.Context()
			k, st := pendingGatewayTools(t)
			facts := st.PendingCallToolRequests("")
			if role == "worker" {
				w := runtime.New(k.WorkerConfig("w", workqueue.Pool{}, nil))
				if did, err := w.Step(ctx); err != nil || !did {
					t.Fatalf("Worker.Step = %v, %v", did, err)
				}
			} else if err := k.Janitor("j", nil, nil, 0).Sweep(ctx); err != nil {
				t.Fatal(err)
			}
			events, err := eventlog.ReadAll(ctx, k.Stores.Log, st.SessionID, st.Seq)
			if err != nil {
				t.Fatal(err)
			}
			var accepted, settled, ended int
			for _, e := range events {
				switch {
				case e.GetInputAccepted() != nil:
					accepted++
					const want = `{"kind":"stream_tool_requested","tool_name":"lookup","tool_call_id":"ok","arguments_json":{"id":42}}`
					if e.GetEnvelope().GetCausalEventId() != facts[0].GetId() || model.Text(e.GetInputAccepted().GetInput()) != want {
						t.Fatalf("工具输入与原始事实不符 %v", e)
					}
				case e.GetStreamToolSettled() != nil:
					settled++
					if e.GetEnvelope().GetCausalEventId() != facts[1].GetId() || e.GetStreamToolSettled().GetDisposition() != v2.StreamToolDisposition_STREAM_TOOL_DISPOSITION_INVALID_PARAMS {
						t.Fatalf("无效参数处置不符 %v", e)
					}
				case e.GetCallEnded() != nil:
					ended++
					if accepted != 1 || settled != 1 || e.GetCallEnded().GetReason() != service.CallEndGatewayLost {
						t.Fatalf("通话未在两条事实处置后按网关失联结束 %v", events)
					}
				}
			}
			if accepted != 1 || settled != 1 || (role == "janitor" && ended != 1) || (role == "worker" && ended != 0) {
				t.Fatalf("接管后的事件不符 %v", events)
			}
		})
	}
}

func TestCallToolRecoveryMissing(t *testing.T) {
	for _, path := range []string{"end", "janitor", "worker", "worker_config"} {
		t.Run(path, func(t *testing.T) {
			ctx := t.Context()
			k, st := pendingGatewayTools(t)
			cfg := k.WorkerConfig("w", workqueue.Pool{}, nil)
			k.Service.RecoverCallTools = nil
			var err error
			switch path {
			case "end":
				err = k.Service.EndCallStream(ctx, st.SessionID, st.ActiveCall.ID, st.ActiveCall.StartedEventID(), service.CallEndHangup, true)
			case "janitor":
				err = k.Janitor("j", nil, nil, 0).Sweep(ctx)
			case "worker":
				_, err = runtime.New(cfg).Step(ctx)
			case "worker_config":
				cfg.RecoverCallTools = nil
				_, err = runtime.New(cfg).Step(ctx)
			}
			if !errors.Is(err, service.ErrExecutionConfiguration) {
				t.Fatalf("缺失恢复器时应返回配置错误，得到 %v", err)
			}
			after, err := k.Service.Load(ctx, st.SessionID)
			if err != nil || after.Seq != st.Seq || after.ActiveCall == nil || len(after.PendingCallToolRequests("")) != 2 {
				t.Fatalf("配置错误后应保留通话和原始工具事实，加载错误 %v", err)
			}
		})
	}
}

func TestGatewayPreservesCallToolRecoveryOverride(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	want := errors.New("custom recovery")
	k := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock: clk,
		RecoverCallTools: func(context.Context, *session.State, string) (bool, error) {
			return false, want
		},
	})
	gw := gateway.New(k, gateway.Options{})
	defer gw.Shutdown()
	if _, err := k.Service.RecoverCallTools(ctx, &session.State{}, ""); !errors.Is(err, want) {
		t.Fatalf("网关装配覆盖了内核的自定义恢复器，得到 %v", err)
	}
}
