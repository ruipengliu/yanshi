package service

import (
	"context"
	"slices"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"google.golang.org/protobuf/proto"
	"yanshi/internal/session"
)

// LocalReadHistory 仅供同进程决策恢复当前执行已消费、尚未压缩的调用。
// 每轮只取自己的不透明快照和当时已见的回执。迟到证据不能改写下一轮已采用的前缀。
// 这些历史快照不得进入公开流或远端 DecideRequest。
func (s *Service) LocalReadHistory(ctx context.Context, st *session.State, execID string) ([]*v1.DecideRequest, error) {
	if err := s.checkExecutionDeletion(ctx, st.SessionID); err != nil {
		return nil, err
	}
	ex := st.Executions[execID]
	if ex == nil || st.Closed != nil || ex.ConsumedSeq > st.Seq || !ex.Active || ex.SourceRunID != execID || ex.StartSeq == 0 || !executionSourceRunOpen(st, ex) {
		return nil, ErrConflict
	}
	after := max(ex.StartSeq-1, st.Compaction.GetThroughSeq())
	var turns []*v1.DecideRequest
	var turn *v1.DecideRequest
	var waiting []string
	for after < ex.ConsumedSeq {
		page, err := s.Store.Log.Read(ctx, st.SessionID, after, int(min(512, ex.ConsumedSeq-after)))
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			return nil, session.ErrGone
		}
		for _, e := range page {
			if e.SessionId != st.SessionID || e.Seq != after+1 || e.Seq > ex.ConsumedSeq {
				return nil, ErrConflict
			}
			after = e.Seq
			if p := e.GetProposalAccepted(); p != nil && p.ExecId == execID {
				turn = &v1.DecideRequest{ExecId: execID, ConsumedSeq: p.ConsumedSeq, BizStateVersion: p.BizStateVersion}
				turns = append(turns, turn)
				waiting = p.WaitEffectIds
			} else {
				// 同一会话可交错写入其他执行的证据，不能据此读取无关结果。
				id := e.GetEffectEvidenceRecorded().GetEffectId()
				if id == "" {
					id = e.GetEffectDispatched().GetEffectId()
				}
				if id == "" {
					id = e.GetEffectCancelRequested().GetEffectId()
				}
				if id == "" || !slices.Contains(waiting, id) {
					continue
				}
			}
			fact := proto.CloneOf(e)
			fact.Envelope = nil
			if p := fact.GetProposalAccepted(); p != nil {
				turn.ExactSnapshot, turn.ExactSnapshotArtifactRef = p.ExactSnapshot, p.ExactSnapshotArtifactRef
				p.ExactSnapshot, p.ExactSnapshotArtifactRef = nil, ""
			}
			turn.NewFacts = append(turn.NewFacts, fact)
		}
	}
	for _, t := range turns {
		if err := s.checkSnapshotSource(ctx, st, t.ExactSnapshotArtifactRef); err != nil {
			return nil, err
		}
		views, err := s.populateEffectResultViews(ctx, st, t.NewFacts)
		if err != nil {
			return nil, err
		}
		t.EffectResults = views
	}
	return turns, nil
}
