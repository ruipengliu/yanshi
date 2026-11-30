package janitor_test

import (
	"bufio"
	"context"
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
	"yanshi/internal/pg"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/presence"
	"yanshi/internal/realtime"
	"yanshi/internal/realtime/fake"
	"yanshi/internal/service"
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
	for _, stage := range []string{"after_start", "before_final"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			clk := gatewayCrashClock()
			core := app.NewCore(app.Postgres(pool, notifier, clk), app.Options{Clock: clk, Agents: gatewayCrashAgents(t)})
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
	voice := &fake.Provider{}
	rt := realtime.NewGateway()
	rt.Register("fake", voice)
	calls := &call.Manager{Service: core.Service, Realtime: rt, Feed: core.FeedSource()}
	stage := os.Getenv("YANSHI_CALL_CRASH_STAGE")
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
