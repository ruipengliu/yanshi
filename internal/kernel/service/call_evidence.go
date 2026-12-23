package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
)

// ReviewedCallText 只保存经过输出审核的通话转写。
type ReviewedCallText struct{ text string }

func (s *Service) ReviewCallText(ctx context.Context, businessLine, sid, text string) (ReviewedCallText, error) {
	if strings.TrimSpace(text) == "" {
		return ReviewedCallText{}, nil
	}
	err := s.moderate(ctx, moderation.ForTranscript(businessLine, sid, "assistant", text))
	if err != nil {
		return ReviewedCallText{}, err
	}
	return ReviewedCallText{text: text}, nil
}

// activeCallFacts 读截至本次乐观并发决策的日志。压缩可裁剪 History，不能移走去重与恢复需要的事实。
func (s *Service) activeCallFacts(ctx context.Context, st *session.State) (string, []*v2.StreamEvidenceRecorded, error) {
	const pageSize = 128
	var facts []*v2.StreamEvidenceRecorded
	for end := st.Seq; end > 0; {
		count := min(end, pageSize)
		page, err := s.Store.Log.Read(ctx, st.SessionID, end-count, int(count))
		if err != nil {
			return "", nil, err
		}
		if uint64(len(page)) != count {
			return "", nil, session.ErrGone
		}
		for i := len(page) - 1; i >= 0; i-- {
			ev := page[i]
			if ev.GetCallStarted() != nil {
				return ev.GetId(), facts, nil
			}
			if f := ev.GetStreamEvidenceRecorded(); f.GetEvidenceVersion() == 1 {
				facts = append(facts, f)
			}
		}
		end -= count
	}
	return "", nil, fmt.Errorf("session %s has active call without CallStarted", st.SessionID)
}

func streamEvidence(f *v2.StreamEvidenceRecorded) *v2.Event {
	return &v2.Event{Payload: &v2.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: f}}
}

func conservativeCallEnd(st *session.State, stream string, facts []*v2.StreamEvidenceRecorded, reason string) []*v2.Event {
	call := st.ActiveCall
	end := callEnded(call.ID, reason)
	if call.DeviceID == "" || stream == "" {
		return []*v2.Event{end}
	}
	f := &v2.StreamEvidenceRecorded{StreamId: stream, TerminalId: call.DeviceID, EvidenceVersion: 1,
		SampleRateHz: realtime.OutputSampleRate, UpperUnknown: true, EndReason: reason}
	for _, last := range facts {
		if last.GetStreamId() != stream || last.GetTerminalId() != call.DeviceID {
			continue
		}
		if last.GetEndReason() == "" {
			f.Generation = last.GetGeneration()
			f.SampleRateHz = last.GetSampleRateHz()
			f.PlayedThrough = last.PlayedThrough
			f.PlaybackCapability = last.GetPlaybackCapability()
		} else if last.GetGeneration() == 0 {
			return []*v2.Event{end}
		}
		// 已结清代次的下界不能移给崩溃前可能已开启的下一代。
		break
	}
	return []*v2.Event{streamEvidence(f), end}
}

// CallFinalTranscript 描述正文审核结果和本轮播放窗口。
type CallFinalTranscript struct {
	Completed bool
	// PlaybackTimeElapsed 表示从首片发出至预计播放结束含宽限均未观察到打断。
	PlaybackTimeElapsed bool
	Reviewed            ReviewedCallText
}

// RecordCallFinal 原子写入代次的最终证据和符合播放条件的已审核正文。
func (s *Service) RecordCallFinal(ctx context.Context, sid string, f *v2.StreamEvidenceRecorded, transcript CallFinalTranscript) error {
	if f.GetEndReason() == "" || f.GetEvidenceVersion() != 1 || f.GetGeneration() == 0 {
		return fmt.Errorf("%w: expected a version 1 FINAL for a known generation", ErrInvalid)
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		return err
	}
	return gone(sid, s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		call := st.ActiveCall
		if st.Closed != nil || call == nil || call.DeviceID != f.GetTerminalId() {
			return session.Decision{}, ErrConflict
		}
		stream, facts, err := s.activeCallFacts(ctx, st)
		if err != nil {
			return session.Decision{}, err
		}
		if stream != f.GetStreamId() {
			return session.Decision{}, ErrConflict
		}
		for _, last := range facts {
			if last.GetEndReason() != "" && last.GetStreamId() == stream && last.GetTerminalId() == call.DeviceID &&
				last.GetGeneration() == f.GetGeneration() {
				return session.Decision{}, nil
			}
		}
		final := proto.CloneOf(f)
		events := []*v2.Event{streamEvidence(final)}
		if transcript.Completed && transcript.Reviewed.text != "" && final.GetEndReason() != "moderation" {
			playback := v2.CallTranscript_PLAYBACK_UNVERIFIED
			confirmed := final.GetPlaybackCapability() == v2.PlaybackCapability_PLAYBACK_CAPABILITY_CONFIRMED
			full := confirmed &&
				final.GetGeneratedThrough() > 0 && final.GetPlayedThrough() >= final.GetGeneratedThrough() && len(final.GetMissingChunks()) == 0
			if full {
				playback = v2.CallTranscript_PLAYBACK_CONFIRMED
				final.HasReliableAlignment = true
				final.ConfirmedSegments = []*v2.ConfirmedStreamSegment{{EndSample: final.GetGeneratedThrough()}}
			}
			if full || !confirmed && final.GetEndReason() == "response_done" && transcript.PlaybackTimeElapsed {
				events = append(events, &v2.Event{Payload: &v2.Event_CallTranscript{CallTranscript: &v2.CallTranscript{
					CallId: call.ID, Role: "assistant", Text: transcript.Reviewed.text, Playback: playback,
				}}})
			}
		}
		return session.Decision{Events: events}, nil
	}))
}

// RenewCall 只更新仍存在的租约。删除或回收之后的心跳无法重建它。
func (s *Service) RenewCall(ctx context.Context, sid, stream string) (bool, error) {
	if s.CallPresence == nil {
		return true, nil
	}
	return s.CallPresence.RenewCall(ctx, sid, stream, s.Store.Clock.Now())
}

// RecoverCalls 由 Janitor 调用。候选在日志提交前保留，回收进程崩溃后仍可重试。
func (s *Service) RecoverCalls(ctx context.Context, now time.Time) error {
	if s.CallPresence == nil {
		return nil
	}
	rows, result := s.CallPresence.ExpiredCalls(ctx, now)
	for _, e := range rows {
		locked, err := s.CallPresence.LockExpiredCall(ctx, e.SessionID, e.ConnID, now)
		if err != nil || !locked {
			result = errors.Join(result, err)
			continue
		}
		err = s.EndCallStream(ctx, e.SessionID, "", e.ConnID, CallEndGatewayLost, false)
		result = errors.Join(result, err)
	}
	return result
}
