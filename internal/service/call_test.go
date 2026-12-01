package service_test

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/ids"
	"yanshi/internal/l1/agentdef"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
	"yanshi/internal/presence"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue/memqueue"
)

func callService(t *testing.T) (*service.Service, string) {
	t.Helper()
	agents, _ := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "echo/any"})
	mlog, mq := memlog.New(), memqueue.New(clock.Real{})
	store := &session.Store{Log: mlog, Waking: mlog.Waking(mq), IDs: ids.Sequential("id"), Clock: clock.Real{}}
	svc := &service.Service{Store: store, Agents: agents, Moderator: moderation.Mock{}}
	sid, err := svc.Create(context.Background(), service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"})
	if err != nil {
		t.Fatal(err)
	}
	return svc, sid
}

func line(call, role, text string) *v1.CallTranscript {
	return &v1.CallTranscript{CallId: call, Role: role, Text: text}
}

// TestCallLifecycle：Call 的开始、转写、派生任务与结束都经 service 写入；新 Call 取代旧的；
// 结束的 Call 不能再写转写或派生任务；关闭 Session 时 Call 随之结束。
func TestCallLifecycle(t *testing.T) {
	ctx := context.Background()
	svc, sid := callService(t)
	var meterIDs []string
	start := func(id string) error {
		cs, err := svc.StartCall(ctx, service.StartCallRequest{SessionID: sid, CallID: id, DeviceID: "phone", Model: "volc/x"})
		if err == nil {
			if cs.State.ActiveCall == nil || cs.State.ActiveCall.ID != id {
				t.Fatalf("state after start has active call %+v, want %s", cs.State.ActiveCall, id)
			}
			meterIDs = append(meterIDs, cs.MeterID)
		}
		return err
	}
	if err := start("a"); err != nil {
		t.Fatal(err)
	}
	if err := start("a"); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("restarting the same call: %v", err)
	}
	if err := svc.AppendTranscript(ctx, sid, line("a", "user", "帮我看看 PPT")); err != nil {
		t.Fatal(err)
	}
	res, err := svc.SubmitFromCall(ctx, sid, "a", "a/t1", model.TextBlocks("读取 PPT 第三页"))
	if err != nil || res.Steered {
		t.Fatalf("run from call: %+v %v", res, err)
	}
	if status, err := svc.InputStatus(ctx, sid, "a/t1"); err != nil || status.Found {
		t.Fatalf("derived Call input status: %+v, %v", status, err)
	}
	if again, err := svc.SubmitFromCall(ctx, sid, "a", "a/t1", model.TextBlocks("读取 PPT 第三页")); err != nil || !again.Duplicate || again.RunID != res.RunID {
		t.Fatalf("retried task: %+v %v", again, err)
	}
	// 新 Call 取代旧 Call：旧 Call 的写入一律冲突，结束旧 Call 是无操作。
	if err := start("b"); err != nil {
		t.Fatal(err)
	}
	if len(meterIDs) != 2 || meterIDs[0] == "" || meterIDs[0] == meterIDs[1] {
		t.Fatalf("meter ids %q: each call needs its own server-generated id", meterIDs)
	}
	if err := svc.AppendTranscript(ctx, sid, line("a", "assistant", "好的")); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("transcript of a replaced call: %v", err)
	}
	if _, err := svc.SubmitFromCall(ctx, sid, "a", "a/t2", model.TextBlocks("x")); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("task from a replaced call: %v", err)
	}
	if err := svc.EndCall(ctx, sid, "a", service.CallEndHangup); err != nil {
		t.Fatal(err)
	}
	// 违规的话不写入。
	if err := svc.AppendTranscript(ctx, sid, line("b", "assistant", "【违规测试】")); !errors.Is(err, moderation.ErrRejected) {
		t.Fatalf("moderated transcript: %v", err)
	}
	if err := svc.AppendTranscript(ctx, sid, line("b", "narrator", "x")); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("bad role: %v", err)
	}
	if err := svc.Close(ctx, sid, "user", ""); err != nil {
		t.Fatal(err)
	}
	st, _ := svc.Load(ctx, sid)
	if st.ActiveCall != nil || st.Closed == nil {
		t.Fatalf("after close: call %+v", st.ActiveCall)
	}
	events, _ := eventlog.ReadAll(ctx, svc.Store.Log, sid, 0)
	var got []string
	for _, e := range events {
		switch p := e.GetPayload().(type) {
		case *v1.Event_CallStarted:
			got = append(got, "start:"+p.CallStarted.GetCallId())
		case *v1.Event_CallTranscript:
			got = append(got, p.CallTranscript.GetRole()+":"+p.CallTranscript.GetText())
		case *v1.Event_CallEnded:
			got = append(got, "end:"+p.CallEnded.GetCallId()+":"+p.CallEnded.GetReason())
		case *v1.Event_RunRequested:
			got = append(got, "run:"+p.RunRequested.GetFromCall())
		}
	}
	want := []string{"start:a", "user:帮我看看 PPT", "run:a", "end:a:replaced", "start:b", "end:b:session_closed"}
	if len(got) != len(want) {
		t.Fatalf("log = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("log = %v, want %v", got, want)
		}
	}
	if err := start("c"); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("call in a closed session: %v", err)
	}
}

func TestCallFinalAndTranscriptAreIdempotent(t *testing.T) {
	ctx := t.Context()
	svc, sid := callService(t)
	start, err := svc.StartCall(ctx, service.StartCallRequest{SessionID: sid, CallID: "call", DeviceID: "phone"})
	if err != nil {
		t.Fatal(err)
	}
	reviewed, err := svc.ReviewCallText(ctx, "bl", sid, "完整的语音转写")
	if err != nil {
		t.Fatal(err)
	}
	base := &v1.StreamEvidenceRecorded{StreamId: start.MeterID, TerminalId: "phone", EvidenceVersion: 1,
		SampleRateHz: 24000, GeneratedThrough: proto.Uint64(12), SentThrough: proto.Uint64(12),
		PossiblyPlayedThrough: proto.Uint64(12), EndReason: "response_done"}
	for i, mode := range []v1.PlaybackCapability{
		v1.PlaybackCapability_PLAYBACK_CAPABILITY_CONFIRMED,
		v1.PlaybackCapability_PLAYBACK_CAPABILITY_NEGOTIATED_NO_ACK,
		v1.PlaybackCapability_PLAYBACK_CAPABILITY_UNSPECIFIED,
		v1.PlaybackCapability_PLAYBACK_CAPABILITY_CONFIRMED,
		v1.PlaybackCapability_PLAYBACK_CAPABILITY_CONFIRMED,
		v1.PlaybackCapability_PLAYBACK_CAPABILITY_UNSPECIFIED,
	} {
		f := proto.CloneOf(base)
		f.Generation = uint64(i + 1)
		f.PlaybackCapability = mode
		if mode == v1.PlaybackCapability_PLAYBACK_CAPABILITY_CONFIRMED {
			f.ReceivedThrough, f.PlayedThrough = proto.Uint64(12), proto.Uint64(12)
		}
		if i == 3 {
			f.EndReason, f.PlayedThrough = "interrupted", proto.Uint64(3)
		}
		if i == 4 {
			f.PlayedThrough = proto.Uint64(3)
		}
		for range 2 {
			if err := svc.RecordCallFinal(ctx, sid, f, service.CallFinalTranscript{
				Completed: i != 3, PlaybackTimeElapsed: i != 3 && i != 5, Reviewed: reviewed,
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	events, err := eventlog.ReadAll(ctx, svc.Store.Log, sid, start.State.Seq)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 9 {
		t.Fatalf("六个代次应写六条 FINAL 与三条转写，实际 %v", events)
	}
	want := []v1.CallTranscript_Playback{v1.CallTranscript_PLAYBACK_CONFIRMED, v1.CallTranscript_PLAYBACK_UNVERIFIED,
		v1.CallTranscript_PLAYBACK_UNVERIFIED}
	for i, mode := range want {
		final, transcript := events[i*2].GetStreamEvidenceRecorded(), events[i*2+1].GetCallTranscript()
		if final.GetGeneration() != uint64(i+1) || transcript.GetPlayback() != mode ||
			transcript.GetText() != "完整的语音转写" || (len(final.GetConfirmedSegments()) == 1) != (i == 0) {
			t.Fatalf("证据 = %v，转写 = %v", final, transcript)
		}
	}
	if f := events[6].GetStreamEvidenceRecorded(); f.GetEndReason() != "interrupted" || len(f.GetConfirmedSegments()) != 0 {
		t.Fatalf("打断证据 = %v", f)
	}
	if f := events[7].GetStreamEvidenceRecorded(); f.GetGeneration() != 5 ||
		f.GetEndReason() != "response_done" || f.GetPlayedThrough() != 3 || len(f.GetConfirmedSegments()) != 0 {
		t.Fatalf("部分播放结束生成的证据 = %v", f)
	}
	if f := events[8].GetStreamEvidenceRecorded(); f.GetGeneration() != 6 || f.PlayedThrough != nil {
		t.Fatalf("预计时间未到的证据 = %v", f)
	}
}

func TestCloseAndCallFinalRace(t *testing.T) {
	ctx := t.Context()
	svc, sid := callService(t)
	start, err := svc.StartCall(ctx, service.StartCallRequest{SessionID: sid, CallID: "call", DeviceID: "phone"})
	if err != nil {
		t.Fatal(err)
	}
	f := &v1.StreamEvidenceRecorded{StreamId: start.MeterID, TerminalId: "phone", EvidenceVersion: 1, Generation: 1, EndReason: "interrupted"}
	barrier := make(chan struct{})
	results := make(chan error, 2)
	go func() {
		<-barrier
		results <- svc.RecordCallFinal(ctx, sid, f, service.CallFinalTranscript{})
	}()
	go func() {
		<-barrier
		results <- svc.Close(ctx, sid, "user", "")
	}()
	close(barrier)
	for range 2 {
		if err := <-results; err != nil && !errors.Is(err, service.ErrConflict) {
			t.Fatal(err)
		}
	}
	events, err := eventlog.ReadAll(ctx, svc.Store.Log, sid, start.State.Seq)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) < 3 || events[len(events)-3].GetStreamEvidenceRecorded().GetStreamId() != start.MeterID ||
		events[len(events)-2].GetCallEnded().GetReason() != service.CallEndSessionClosed || events[len(events)-1].GetSessionClosed() == nil {
		t.Fatalf("关闭事务的日志尾部 = %v", events)
	}
	if err := svc.RecordCallFinal(ctx, sid, f, service.CallFinalTranscript{}); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("关闭后的 FINAL = %v", err)
	}
}

func TestConflictingCallStartRemovesOnlyNewLease(t *testing.T) {
	ctx := t.Context()
	svc, sid := callService(t)
	svc.CallPresence = presence.NewMem()
	req := service.StartCallRequest{SessionID: sid, CallID: "call", DeviceID: "phone"}
	start, err := svc.StartCall(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	wantSlot, err := ids.SessionSlotOf(sid)
	if err != nil {
		t.Fatal(err)
	}
	if slot, err := ids.SlotOf(start.MeterID); err != nil || slot != wantSlot {
		t.Fatalf("流 ID %q 的槽位 = %d，错误 = %v", start.MeterID, slot, err)
	}
	checkConflict := func() {
		t.Helper()
		if _, err := svc.StartCall(ctx, req); !errors.Is(err, service.ErrConflict) {
			t.Fatalf("开始通话的错误 = %v", err)
		}
		rows, _, err := svc.CallPresence.List(ctx, sid, svc.Store.Clock.Now())
		if err != nil || len(rows) != 1 || rows[0].ConnID != start.MeterID {
			t.Fatalf("冲突后的租约 = %v，错误 = %v", rows, err)
		}
	}
	checkConflict()
	if err := svc.Close(ctx, sid, "user", ""); err != nil {
		t.Fatal(err)
	}
	checkConflict()
}
