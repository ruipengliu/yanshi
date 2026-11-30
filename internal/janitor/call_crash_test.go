package janitor_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/call"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog"
	"yanshi/internal/live"
	"yanshi/internal/model/script"
	"yanshi/internal/pg"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/presence"
	"yanshi/internal/realtime"
	"yanshi/internal/realtime/fake"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/workqueue"
)

func gatewayCrashClock() *clock.Fake {
	return clock.NewFake(time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC))
}

func gatewayCrashAgents(t *testing.T) *agentdef.Registry {
	t.Helper()
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "voice", Version: "1", Model: "echo/any",
		Call: agentdef.CallConfig{Model: "fake/voice"}})
	if err != nil {
		t.Fatal(err)
	}
	return agents
}

func TestRecoverCallAfterGatewayKillPG(t *testing.T) {
	pool, notifier := pgtest.Fresh(t)
	var schema string
	if err := pool.QueryRow(t.Context(), "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	for _, stage := range []string{"after_start", "before_final", "after_tool_fact", "after_tool_fact_before_sweep"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			clk := gatewayCrashClock()
			core := app.NewCore(app.Postgres(pool, notifier, clk), app.Options{Clock: clk, Agents: gatewayCrashAgents(t), Model: script.Provider{}})
			sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "voice"})
			if err != nil {
				t.Fatal(err)
			}
			gatewayCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			gateway := exec.CommandContext(gatewayCtx, os.Args[0], "-test.run=^TestCallCrashGatewayProcess$")
			gateway.Env = append(os.Environ(), "YANSHI_CALL_CRASH_SESSION="+sid, "YANSHI_CALL_CRASH_SCHEMA="+schema, "YANSHI_CALL_CRASH_STAGE="+stage)
			gateway.Stderr = os.Stderr
			stdout, err := gateway.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := gateway.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if gateway.ProcessState == nil {
					_ = gateway.Process.Kill()
					_ = gateway.Wait()
				}
			})
			var stream string
			for scanner := bufio.NewScanner(stdout); scanner.Scan(); {
				if id, ok := strings.CutPrefix(scanner.Text(), "call-crash-ready "); ok {
					stream = id
					break
				}
				t.Log(scanner.Text())
			}
			if stream == "" {
				t.Fatal("网关未到达目标崩溃点")
			}
			if err := gateway.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			if err := gateway.Wait(); err == nil {
				t.Fatal("网关未被信号终止")
			}
			if strings.HasPrefix(stage, "after_tool_fact") {
				checkToolAfterGatewayKill(t, core, sid, stream, clk, stage == "after_tool_fact_before_sweep")
				return
			}
			// 进程已死亡。之后仅推进维护循环，无终端流量和业务请求。
			clk.Advance(presence.TTL)
			if err := core.Janitor("j", nil, nil, 0).Sweep(ctx); err != nil {
				t.Fatal(err)
			}
			events, err := eventlog.ReadAll(ctx, core.Stores.Log, sid, 0)
			if err != nil {
				t.Fatal(err)
			}
			if len(events) != 4 {
				t.Fatalf("网关死亡后的日志 = %v", events)
			}
			f := events[2].GetStreamEvidenceRecorded()
			if f.GetStreamId() != stream || f.GetGeneration() != 0 || !f.GetUpperUnknown() ||
				f.PlayedThrough != nil || events[3].GetCallEnded().GetReason() != service.CallEndGatewayLost {
				t.Fatalf("网关死亡后的日志尾部 = %v", events[2:])
			}
		})
	}
}

func TestCallCrashGatewayProcess(t *testing.T) {
	sid := os.Getenv("YANSHI_CALL_CRASH_SESSION")
	if sid == "" {
		return
	}
	ctx := t.Context()
	pool, err := pg.Open(ctx, pgtest.DSN(t), os.Getenv("YANSHI_CALL_CRASH_SCHEMA"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	// 父进程独立推进虚拟时钟，确保本进程被杀之前窗口未计时结束。
	clk := gatewayCrashClock()
	notify := pg.NewNotifier(pool, nil)
	core := app.NewCore(app.Postgres(pool, notify, clk), app.Options{Clock: clk, Agents: gatewayCrashAgents(t), Live: live.NewMemBus()})
	stage := os.Getenv("YANSHI_CALL_CRASH_STAGE")
	if strings.HasPrefix(stage, "after_tool_fact") {
		start, err := core.Service.StartCall(ctx, service.StartCallRequest{
			SessionID: sid, CallID: "call", DeviceID: "phone", Model: "fake/voice",
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := core.Service.RecordCallToolRequest(ctx, sid, &v1.StreamToolRequested{
			StreamId: start.MeterID, Generation: 1, ProviderToolCallId: "tool", ToolName: "run_task",
			Params: []byte(`{"task":"测试通话恢复"}`),
		}); err != nil {
			t.Fatal(err)
		}
		// 没有启动订阅方或 Worker，在持久提交后等父进程杀掉本进程。
		fmt.Fprintln(os.Stdout, "call-crash-ready "+start.MeterID)
		<-ctx.Done()
		return
	}
	voice := &fake.Provider{}
	rt := realtime.NewGateway()
	rt.Register("fake", voice)
	calls := &call.Manager{Service: core.Service, Realtime: rt, Feed: core.FeedSource()}
	var stream string
	_, err = calls.Start(ctx, call.StartRequest{SessionID: sid, CallID: "call", DeviceID: "phone"}, func(event *v1.CallEvent) error {
		if ready := event.GetReady(); ready != nil {
			stream = ready.GetStreamId()
			if stage == "after_start" {
				fmt.Fprintln(os.Stdout, "call-crash-ready "+stream)
			}
		}
		if event.GetResponseDone() != nil && stage == "before_final" {
			fmt.Fprintln(os.Stdout, "call-crash-ready "+stream)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if stage == "before_final" {
		voice.Sessions()[0].Emit(
			realtime.Event{Kind: realtime.AssistantAudio, ResponseID: "response", Audio: []byte{1, 2}},
			realtime.Event{Kind: realtime.ResponseDone, ResponseID: "response"},
		)
	}
	<-ctx.Done()
}

func checkToolAfterGatewayKill(t *testing.T, core *app.Core, sid, stream string, clk *clock.Fake, sweepFirst bool) {
	t.Helper()
	ctx := t.Context()
	events, err := eventlog.ReadAll(ctx, core.Stores.Log, sid, 0)
	if err != nil || len(events) != 3 || events[2].GetStreamToolRequested().GetStreamId() != stream {
		t.Fatalf("进程被杀时应只有已提交的工具事实：%v，错误 = %v", events, err)
	}
	fact := events[2]
	if sweepFirst {
		clk.Advance(presence.TTL)
		if err := core.Janitor("j", nil, nil, 0).Sweep(ctx); err != nil {
			t.Fatal(err)
		}
	}
	w := runtime.New(core.WorkerConfig("restarted", workqueue.Pool{}, nil))
	for range 12 {
		worked, err := w.Step(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !worked {
			break
		}
	}
	if !sweepFirst {
		res, err := core.Service.SubmitCallTool(ctx, sid, fact, "测试通话恢复")
		if err != nil || res == nil || !res.Duplicate || res.RunID == "" {
			t.Fatalf("重放应返回首次输入的回执：%+v，错误 = %v", res, err)
		}
	} else if _, err := core.Service.SubmitCallTool(ctx, sid, fact, "测试通话恢复"); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("清扫结清后重放应拒绝，错误 = %v", err)
	}
	events, err = eventlog.ReadAll(ctx, core.Stores.Log, sid, fact.GetSeq())
	if err != nil {
		t.Fatal(err)
	}
	var requested, completed int
	var runID string
	for _, e := range events {
		if run := e.GetRunRequested(); run != nil {
			requested++
			runID = run.GetRunId()
			if run.GetFromCall() != "call" || e.GetEnvelope().GetCausalEventId() != fact.GetId() {
				t.Fatalf("派生来源错误：%v", e)
			}
		}
		if end := e.GetRunCompleted(); end != nil && end.GetRunId() == runID {
			completed++
		}
		if e.GetSteered() != nil {
			t.Fatal("重放重复插话")
		}
	}
	if requested != 1 || completed != 1 {
		t.Fatalf("恢复后开始 %d 次，完成 %d 次", requested, completed)
	}
}
