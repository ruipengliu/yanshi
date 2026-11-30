package sim

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/askuser"
	"yanshi/internal/eventlog"
	"yanshi/internal/model"
	"yanshi/internal/presence"
	"yanshi/internal/service"
	"yanshi/internal/session"
)

// Call 的模拟（docs/design/m3-call.md）：模拟中转 Call 的进程经 service 写入的日志——开始（可能取代旧 Call）、
// 双方的转写、派生任务（run_task，可能以同一 ID 重试）、结束。中转进程对"哪个 Call 在进行中"的认识可能过时：
// 被新 Call 取代、Session 被关闭或删除之后，它的写入须被拒绝（ErrConflict / ErrNotFound），而不是写进日志。
// 日志的合法性由 CheckInvariants 的完整回放检查，转写的内容安全由 checkModeration 检查。

// callStep 执行一个中转进程的动作。w.calls 是各 Session 上"中转进程以为进行中"的 Call。
func (w *World) callStep() error {
	ctx := context.Background()
	sid := w.sessions[w.rng.IntN(len(w.sessions))]
	if len(w.deleted) > 0 && w.chance(0.1) {
		sid = w.deleted[w.rng.IntN(len(w.deleted))]
	}
	// 偏向正在等回答的 Session：通话中的话回答提问（经语音模型转述的打字回答）少见，但须覆盖。它还没有通话时先开始一个，
	// 并在同一步中派生任务：只在"等回答"与"通话中"恰好同时发生时才偏向的话，300 个种子中只有一两次，任何改变随机序列的
	// 改动都可能使它归零。
	asking := false
	if q := w.asking(); q != "" && w.chance(0.8) {
		sid, asking = q, true
	}
	callID := w.calls[sid]
	if callID == "" || !asking && w.chance(0.1) {
		w.nextCall++
		id := fmt.Sprintf("vc-%d", w.nextCall)
		started, err := w.svc.StartCall(ctx, service.StartCallRequest{SessionID: sid, CallID: id, DeviceID: "phone", Model: "volc/sim", Voice: "v"})
		if w.callRejected(err) || w.submitOverQuota(err) {
			w.tracef("call start %s rejected: %v", sid, err)
			return nil
		}
		if err != nil {
			return fmt.Errorf("start call: %w", err)
		}
		if callID != "" {
			w.Stats.CallsReplaced++
		}
		w.Stats.CallsStarted++
		w.calls[sid] = id
		w.callStreams[sid] = started.MeterID
		w.tracef("call start %s %s", sid, id)
		if err := w.injectStreamFacts(ctx, started); err != nil {
			return err
		}
		if !asking {
			return nil
		}
		callID = id
	}
	x := w.rng.Float64()
	if asking {
		x = 0.7
	}
	switch {
	case x < 0.55:
		role := "user"
		if w.chance(0.5) {
			role = "assistant"
		}
		t := &v1.CallTranscript{CallId: callID, Role: role, Text: fmt.Sprintf("话 %d", w.rng.IntN(1000)), Interrupted: role == "assistant" && w.chance(0.2)}
		var err error
		if role == "user" {
			err = w.svc.AppendTranscript(ctx, sid, t)
		} else {
			err = w.finalizeSimSpeech(ctx, sid, w.callStreams[sid], t)
		}
		if w.submitModerated(err) {
			w.Stats.CallTranscriptsBlocked++
			w.tracef("call transcript %s rejected by moderation", callID)
			return nil
		}
		if w.callRejected(err) {
			w.hangup(sid, callID, err)
			return nil
		}
		if err != nil {
			return fmt.Errorf("call transcript: %w", err)
		}
		w.Stats.CallTranscripts++
		w.tracef("call transcript %s %s", callID, role)
	case x < 0.85:
		w.nextInput++
		inputID := fmt.Sprintf("%s/t%d", callID, w.nextInput)
		input := model.TextBlocks(fmt.Sprintf("task %d", w.rng.IntN(1000)))
		res, err := w.svc.SubmitFromCall(ctx, sid, callID, inputID, input)
		if w.submitModerated(err) || w.submitOverQuota(err) {
			w.tracef("call task %s rejected: %v", callID, err)
			return nil
		}
		if w.callRejected(err) {
			w.hangup(sid, callID, err)
			return nil
		}
		if err != nil {
			return fmt.Errorf("call task: %w", err)
		}
		w.Stats.CallTasks++
		if res.Answered != "" {
			// 通话中的话回答了 Run 正在等的提问（ADR-0025 的打字回答，经语音模型转述）：回答须标明来自 Call，
			// Memory 写入闸门才不会把转述当作用户的原话。
			w.Stats.CallAnswers++
			if err := w.checkCallAnswer(sid, res.Answered, callID); err != nil {
				return err
			}
		}
		w.tracef("call task %s → %s steered=%v answered=%q", callID, res.RunID, res.Steered, res.Answered)
		if w.chance(0.2) {
			// 中转进程没收到结果（如 Session 存储超时）而以同一 ID 重试。
			return w.retrySubmitFrom(sid, callID, inputID, input, res)
		}
	case x >= 0.95:
		return w.recoverCall(ctx, sid, callID, w.callStreams[sid])
	default:
		err := w.svc.EndCallStream(ctx, sid, callID, w.callStreams[sid], service.CallEndHangup, true)
		if err != nil && !errors.Is(err, service.ErrNotFound) {
			return fmt.Errorf("end call: %w", err)
		}
		delete(w.calls, sid)
		delete(w.callStreams, sid)
		w.tracef("call end %s", callID)
	}
	return nil
}

func (w *World) finalizeSimSpeech(ctx context.Context, sid, stream string, transcript *v1.CallTranscript) error {
	st, err := w.svc.Load(ctx, sid)
	if err != nil {
		return err
	}
	if st.ActiveCall == nil || st.ActiveCall.ID != transcript.GetCallId() {
		return service.ErrConflict
	}
	reviewed, err := w.svc.ReviewCallText(ctx, st.Created.GetBusinessLine(), sid, transcript.GetText())
	if err != nil {
		return err
	}
	f := &v1.StreamEvidenceRecorded{
		StreamId: stream, TerminalId: "phone", Generation: st.Seq, EvidenceVersion: 1, SampleRateHz: 24000,
		EndReason: "response_done", GeneratedThrough: proto.Uint64(2400), SentThrough: proto.Uint64(2400),
		PossiblyPlayedThrough: proto.Uint64(2400),
	}
	if transcript.GetInterrupted() {
		f.EndReason = "interrupted"
	}
	// 模拟的自然结束同时代表预计播放时长已经过去。
	finished := !transcript.GetInterrupted()
	return w.svc.RecordCallFinal(ctx, sid, f, service.CallFinalTranscript{
		Completed: finished, PlaybackTimeElapsed: finished, Reviewed: reviewed,
	})
}

func (w *World) recoverCall(ctx context.Context, sid, callID, stream string) error {
	st, err := w.svc.Load(ctx, sid)
	if w.callRejected(err) {
		w.hangup(sid, callID, err)
		return nil
	}
	if err != nil || st.ActiveCall == nil || st.ActiveCall.ID != callID {
		return err
	}
	now := w.clock.Now()
	if err := w.stores.Presence.Put(ctx, &presence.Entry{
		SessionID: sid, ConnID: stream, DeviceID: "phone", Kind: presence.KindCall, Expires: now,
	}); err != nil {
		return err
	}
	if err := w.janitors[0].Sweep(ctx); err != nil {
		return err
	}
	events, err := eventlog.ReadAll(ctx, w.log, sid, st.Seq)
	if err != nil {
		return err
	}
	if len(events) != 2 || events[1].GetCallEnded().GetReason() != service.CallEndGatewayLost {
		return fmt.Errorf("invariant: expired call %s did not end in the janitor scan", callID)
	}
	if f := events[0].GetStreamEvidenceRecorded(); f.GetStreamId() != stream || !f.GetUpperUnknown() || f.PossiblyPlayedThrough != nil {
		return fmt.Errorf("invariant: expired call %s has invalid FINAL: %v", callID, f)
	}
	w.Stats.CallRecoveries++
	w.hangup(sid, callID, service.ErrConflict)
	return nil
}

func (w *World) checkStaleCallFinal(ctx context.Context, sid, stream string, expected error) error {
	if stream == "" {
		return nil
	}
	err := w.svc.RecordCallFinal(ctx, sid, &v1.StreamEvidenceRecorded{
		StreamId: stream, Generation: 2, TerminalId: "phone", EvidenceVersion: 1, EndReason: "interrupted",
	}, service.CallFinalTranscript{})
	if !errors.Is(err, expected) {
		return fmt.Errorf("invariant: stale FINAL for %s returned %v, want %v", sid, err, expected)
	}
	return nil
}

// injectStreamFacts 覆盖通话事实的日志、快照和差分回放，绕过尚未接入的媒体生产者。
func (w *World) injectStreamFacts(ctx context.Context, started *service.CallStart) error {
	tool := &v1.Event{Payload: &v1.Event_StreamToolRequested{StreamToolRequested: &v1.StreamToolRequested{
		StreamId: started.MeterID, Generation: 1, ProviderToolCallId: "sim-tool", ToolName: "run_task", Params: []byte(`{}`),
		Provenance: v1.Provenance_PROVENANCE_MODEL_RELAY,
	}}}
	evidence := &v1.Event{Payload: &v1.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: &v1.StreamEvidenceRecorded{
		StreamId: started.MeterID, TerminalId: "phone", Generation: 1, EvidenceVersion: 1, SampleRateHz: 24000,
		PlaybackCapability: v1.PlaybackCapability_PLAYBACK_CAPABILITY_CONFIRMED,
		GeneratedThrough:   proto.Uint64(2400), SentThrough: proto.Uint64(1920), ReceivedThrough: proto.Uint64(960),
		PlayedThrough: proto.Uint64(480), PossiblyPlayedThrough: proto.Uint64(960),
		MissingChunks: []*v1.StreamSequenceRange{{FromSeq: 3, ThroughSeq: 3}}, EndReason: "response_done",
		HasReliableAlignment: true, ConfirmedSegments: []*v1.ConfirmedStreamSegment{{EndSample: 480, ContentRef: "sim-content"}},
	}}}
	if err := w.store.Commit(ctx, started.State, tool, evidence); err != nil {
		return fmt.Errorf("append simulated stream facts: %w", err)
	}
	w.Stats.StreamFactCommits++
	duplicate := &v1.Event{Payload: tool.GetPayload()}
	if err := w.store.Commit(ctx, started.State, duplicate); !errors.Is(err, session.ErrInvalid) {
		return fmt.Errorf("invariant: duplicate stream tool request returned %v", err)
	}
	w.Stats.StreamToolDuplicates++
	return nil
}

// checkCallAnswer 检查对提问 q 的回答记下了它来自 Call。
func (w *World) checkCallAnswer(sid, q, callID string) error {
	events, err := eventlog.ReadAll(context.Background(), w.log, sid, 0)
	if err != nil {
		return err
	}
	for _, e := range events {
		if r := e.GetToolResult(); r != nil && r.GetCallId() == q {
			if r.GetFromCall() != callID {
				return fmt.Errorf("invariant: answer to %s from call %s recorded with from_call %q", q, callID, r.GetFromCall())
			}
			return nil
		}
	}
	return fmt.Errorf("invariant: answer to %s from call %s not in the log", q, callID)
}

// asking 返回一个有进行中提问的 Session；没有时返回空串。
func (w *World) asking() string {
	for _, sid := range w.sessions {
		st, err := w.svc.Load(context.Background(), sid)
		if err != nil {
			continue
		}
		if a := st.Active(); a != nil {
			for _, c := range a.Calls {
				if c.Dispatched() && c.NodeID == askuser.NodeID {
					return sid
				}
			}
		}
	}
	return ""
}

// callRejected 报告 Call 的写入是否因 Call 不在进行中、Session 已关闭或已删除而被拒绝（预期结果）。
func (w *World) callRejected(err error) bool {
	if errors.Is(err, service.ErrConflict) || errors.Is(err, service.ErrNotFound) {
		w.Stats.CallConflicts++
		return true
	}
	return false
}

// hangup 是中转进程发现 Call 已结束后的挂断：不再写入。
func (w *World) hangup(sid, callID string, err error) {
	if w.calls[sid] == callID {
		delete(w.calls, sid)
		delete(w.callStreams, sid)
	}
	w.tracef("call %s hung up: %v", callID, err)
}

// retrySubmitFrom 与 retrySubmit 相同，用于 Call 派生的任务。
func (w *World) retrySubmitFrom(sid, callID, inputID string, input []*v1.ContentBlock, first *service.SubmitResult) error {
	st, err := w.svc.Load(context.Background(), sid)
	if err != nil {
		return nil
	}
	res, err := w.svc.SubmitFromCall(context.Background(), sid, callID, inputID, input)
	if err != nil {
		return fmt.Errorf("retry of call task %s: %w", inputID, err)
	}
	after, err := w.svc.Load(context.Background(), sid)
	if err != nil {
		return err
	}
	if !res.Duplicate || res.RunID != first.RunID || after.Seq != st.Seq {
		return fmt.Errorf("invariant: retry of call task %s returned %+v (first %+v), log %d→%d", inputID, res, first, st.Seq, after.Seq)
	}
	w.Stats.DuplicateInputs++
	return nil
}
