package e2e

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	"github.com/ruipengliu/yanshi/internal/platform/realtime/fake"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

func TestGoldenPath2GatewayProcess(t *testing.T) {
	schema := os.Getenv("YANSHI_GOLDEN_GATEWAY_SCHEMA")
	if schema == "" {
		return
	}
	seed, err := strconv.ParseUint(os.Getenv("YANSHI_GOLDEN_GATEWAY_SEED"), 10, 64)
	goldenMust(t, err)
	ctx := t.Context()
	pool, err := pg.Open(ctx, pgtest.DSN(t), schema)
	goldenMust(t, err)
	defer pool.Close()
	clk := clock.NewFake(time.Unix(100, 0))
	notifier := pg.NewNotifier(pool, nil)
	go notifier.Run(ctx)
	st := pgStores(pool, notifier)
	st.clock, st.Stores = clk, pgwiring.Postgres(pool, notifier, clk)
	st.voice = &fake.Provider{Script: &fake.Script{Reply: func(string) []realtime.Event {
		script, _ := goldenReply(seed, 1, 3, true)
		return script
	}}}
	server := instance(t, st, 0, true)
	// 测试 JWT 只经父子进程管道传递。
	fmt.Fprintln(os.Stdout, server.URL, mustSign("u"))
	<-ctx.Done()
}

func goldenGatewayProcess(ctx context.Context, t *testing.T, schema string, seed uint64) (*exec.Cmd, string, nodesdk.TokenSource) {
	t.Helper()
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestGoldenPath2GatewayProcess$")
	child.Env = append(os.Environ(), "YANSHI_GOLDEN_GATEWAY_SCHEMA="+schema, fmt.Sprintf("YANSHI_GOLDEN_GATEWAY_SEED=%d", seed))
	child.Stderr = os.Stderr
	stdout, err := child.StdoutPipe()
	goldenMust(t, err)
	goldenMust(t, child.Start())
	t.Cleanup(func() {
		if child.ProcessState == nil {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
	})
	ready := bufio.NewScanner(stdout)
	if !ready.Scan() {
		t.Fatal("子进程未启动二进制 WS 网关")
	}
	fields := strings.Fields(ready.Text())
	if len(fields) != 2 || !strings.HasPrefix(fields[0], "http://") {
		t.Fatal("子进程未返回预期的网关地址")
	}
	return child, fields[0], func(context.Context) (string, error) { return fields[1], nil }
}

type goldenRecoveryLog struct {
	eventlog.Log
	batches [][]*v2.Event
}

func (l *goldenRecoveryLog) Append(ctx context.Context, scope lifecycle.Scope, seq uint64, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	next, err := l.Log.Append(ctx, scope, seq, envelopes, events...)
	if err == nil {
		l.batches = append(l.batches, events)
	}
	return next, err
}

func goldenCrash(t *testing.T, seed uint64, afterFinal bool) goldenTrace {
	if os.Getenv("YANSHI_TRACE_OUT") != "" && os.Getenv("YANSHI_TEST_PG") == "" {
		t.Fatal("导出崩溃轨迹需要配置 YANSHI_TEST_PG")
	}
	pool, notifier := pgtest.Fresh(t)
	var schema string
	goldenMust(t, pool.QueryRow(t.Context(), "SELECT current_schema()").Scan(&schema))
	ctx, player, media, _, handler := goldenScenario(t, seed)
	crashCtx, stop := context.WithCancel(ctx)
	defer stop()
	child, url, token := goldenGatewayProcess(crashCtx, t, schema, seed)
	w := newGoldenWire(crashCtx, t, url, nil)
	client := goldenPlaybackClientAuth(crashCtx, t, w.srv.URL, "phone", token)
	sid, err := client.CreateSession(ctx, "dev", "")
	goldenMust(t, err)
	call, err := client.StartCall(ctx, sid, handler)
	goldenMust(t, err)
	stream := call.StreamID()
	goldenMust(t, call.SendAudio(ctx, fake.Utterance("开始这轮对话")))
	done := goldenWaitEvent(ctx, t, media, func(e *v2.CallEvent) bool { return e.GetResponseDone() != nil }).GetResponseDone()
	g := done.GetGeneration()
	trace := newGoldenTrace("gatewayRecovery", g)
	trace.media(t, w, g, 3, true)
	a := goldenPlaybackNext(ctx, t, w.acks)
	trace.ack(t, stream, a, !afterFinal)
	clk := clock.NewFake(time.Unix(100, 0))
	st := pgStores(pool, notifier)
	st.clock, st.Stores = clk, pgwiring.Postgres(pool, notifier, clk)
	finalCount := 1
	if afterFinal {
		finalCount++
		w.ack(a)
		trace.play(player.consume(t, 6))
		goldenReport(t, call, player, g)
		if !call.PlaybackDrained(g) {
			t.Fatal("崩溃前无法结清完整消费")
		}
		a = goldenPlaybackNext(ctx, t, w.acks)
		trace.ack(t, stream, a, false)
		w.ack(a)
		f := goldenAwaitFinal(t, st.Log, sid, g)
		player.check(t, f.fact)
		trace.final(t, f, "terminal_final", 1)
	} else {
		trace.play(player.consume(t, 1))
		goldenReport(t, call, player, g)
		a = goldenPlaybackNext(ctx, t, w.acks)
		trace.ack(t, stream, a, true)
		if f := goldenFinals(t, st.Log, sid); len(f) != 0 {
			t.Fatal("目标崩溃点前已存在 FINAL")
		}
	}
	goldenMust(t, child.Process.Kill())
	if err := child.Wait(); err == nil {
		t.Fatal("网关未被强杀")
	}
	stop()
	trace.action("crash")
	trace.action("disconnect")
	// 旧连接与旧进程均已消失，重新打开同一批持久 stores。
	log := &goldenRecoveryLog{Log: st.Log}
	st.Log = log
	core := wiring.New(st.Stores, wiring.Options{Clock: clk})
	requests := make(chan *model.Request, 1)
	st.onModelRequest = func(req *model.Request) { requests <- req }
	st.voice = &fake.Provider{}
	gateway := instance(t, st, 0, true)
	clk.Advance(presence.TTL)
	jan := core.Janitor("golden-recovery", nil, nil, 0)
	goldenMust(t, jan.Sweep(ctx))
	goldenMust(t, jan.Sweep(ctx))
	if len(log.batches) != 1 || len(log.batches[0]) != 2 || log.batches[0][1].GetCallEnded().GetReason() != service.CallEndGatewayLost {
		t.Fatal("恢复证据与 CallEnded 没有在同一事务提交一次")
	}
	f := log.batches[0][0].GetStreamEvidenceRecorded()
	if f.GetStreamId() != stream || f.GetTerminalId() != "phone" || f.GetGeneration() != 0 || !f.GetUpperUnknown() ||
		f.PossiblyPlayedThrough != nil || f.PlayedThrough != nil {
		t.Fatalf("网关和端失联后的证据 = %v", f)
	}
	trace.action("recoverCall")
	trace.final(t, goldenFinal{fact: f}, "gateway_crash", finalCount)
	trace.assert("not(callActive) and world.log[world.log.length() - 1].reason == \"callEnded\" and world.log[world.log.length() - 1].txn == evidenceLog[evidenceLog.length() - 1].txn")
	trace.action("retryRecovery")
	if finals := goldenFinals(t, st.Log, sid); len(finals) != finalCount {
		t.Fatal("恢复重复或遗漏了最终证据")
	}
	if !afterFinal {
		// 恢复后用同一持久存储启动真实 Worker，分别捕获文字和语音模型入口。
		st.Log = log.Log
		workerGateway := instance(t, st, 1, true)
		resumed := goldenPlaybackClient(ctx, t, workerGateway.URL, "phone")
		const resume = "恢复后的新文字输入"
		_, _, err = resumed.SubmitText(ctx, sid, resume)
		goldenMust(t, err)
		req := goldenPlaybackNext(ctx, t, requests)
		var text strings.Builder
		for _, message := range req.Messages {
			text.WriteString(model.Text(message.Content))
		}
		if !strings.Contains(text.String(), resume) || strings.Contains(text.String(), "Ahead1") {
			t.Fatal("恢复后的真实 Run 请求带入未播放转写或缺少新输入")
		}
		fresh := goldenPlaybackClient(ctx, t, gateway.URL, "phone")
		next, err := fresh.StartCall(ctx, sid, nodesdk.CallHandler{})
		goldenMust(t, err)
		var found bool
		for _, turn := range st.voice.Sessions()[0].Config.History {
			if strings.Contains(turn.Text, "Ahead1") {
				t.Fatal("重开 Call 的提供方历史带入未播放转写")
			}
			found = found || strings.Contains(turn.Text, resume)
		}
		if !found {
			t.Fatal("重开 Call 的提供方历史缺少恢复后的文字输入")
		}
		goldenMust(t, next.Hangup(ctx))
	}
	t.Logf("seed=%d 强杀重建=1 FINAL 后=%t 端失联=1 未知上界=1", seed, afterFinal)
	return trace
}
