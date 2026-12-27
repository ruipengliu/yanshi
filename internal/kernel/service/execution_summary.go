package service

import (
	"context"
	"errors"
	"fmt"
	"slices"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/summary/pgsummary"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

func (s *Service) validSummaries(ctx context.Context, st *session.State) ([]*v2.SummaryCheckpointMeta, error) {
	if s.Summaries == nil {
		return nil, nil
	}
	rows, err := s.Summaries.ListValid(ctx, st.SessionID, st.Seq)
	if err != nil {
		return nil, err
	}
	return s.filterValidSummaries(ctx, st, rows)
}

func (s *Service) validSummariesLive(ctx context.Context, st *session.State) ([]*v2.SummaryCheckpointMeta, bool, error) {
	if s.Summaries == nil {
		return nil, false, nil
	}
	lr, ok := s.Summaries.(interface {
		ListValidLive(context.Context, string, uint64) ([]summary.Checkpoint, bool, error)
	})
	if !ok || !isIntegratedDeletions(s.Deletions) {
		return nil, false, nil
	}
	if st.NoSummaryCheckpointsClean(pgsummary.SnapshotWriteGen(), pglifecycle.SnapshotMarkGen()) {
		return nil, true, nil
	}
	rows, deleted, err := lr.ListValidLive(ctx, st.SessionID, st.Seq)
	if err != nil {
		return nil, true, err
	}
	if deleted {
		return nil, true, session.ErrGone
	}
	out, err := s.filterValidSummaries(ctx, st, rows)
	return out, true, err
}

func (s *Service) filterValidSummaries(ctx context.Context, st *session.State, rows []summary.Checkpoint) ([]*v2.SummaryCheckpointMeta, error) {
	byID := make(map[string]summary.Checkpoint, len(rows))
	for _, c := range rows {
		byID[c.SummaryID] = c
	}
	checked := make(map[string]bool, len(rows))
	var canRecall func(string) (bool, error)
	canRecall = func(id string) (bool, error) {
		if valid, ok := checked[id]; ok {
			return valid, nil
		}
		c, ok := byID[id]
		if !ok {
			return false, nil
		}
		checked[id] = false
		for _, parent := range c.ParentSummaryIDs {
			if valid, err := canRecall(parent); !valid || err != nil {
				return false, err
			}
		}
		if s.RevocationChecker != nil && len(c.SourceDependencies) > 0 && pg.CheckPool(ctx, nil) != nil {
			return false, fmt.Errorf("%w: summary revocations require a transaction-free context", ErrExecutionConfiguration)
		}
		err := summary.CheckSources(ctx, s.RevocationChecker, st.Created.GetBusinessLine(), st.Created.GetEndUser(), c.SourceDependencies)
		if errors.Is(err, summary.ErrRevoked) {
			return false, nil
		}
		checked[id] = err == nil
		return checked[id], err
	}
	var out []*v2.SummaryCheckpointMeta
	for _, c := range rows {
		valid, err := canRecall(c.SummaryID)
		if err != nil {
			return nil, err
		}
		if valid {
			out = append(out, summaryMeta(c))
		}
	}
	return out, nil
}

func summaryMeta(c summary.Checkpoint) *v2.SummaryCheckpointMeta {
	m := &v2.SummaryCheckpointMeta{
		SummaryId: c.SummaryID, BizVersion: c.BizVersion, StrategyVersion: c.StrategyVersion, SummaryRef: c.SummaryRef,
		FromSeq: c.FromSeq, ThroughSeq: c.ThroughSeq, ParentSummaryIds: slices.Clone(c.ParentSummaryIDs),
	}
	for _, src := range c.SourceDependencies {
		m.SourceDependencies = append(m.SourceDependencies, &v2.SourceVersion{
			SourceKind: src.Kind, SourceId: src.ID, SourceEpoch: src.Epoch, VersionRef: src.VersionRef,
		})
	}
	return m
}

type publishedSummary struct {
	checkpoint summary.Checkpoint
	sources    []summary.SourceVersion
	bl, eu     string
}

func executionSummaryError(err error) error {
	switch {
	case errors.Is(err, summary.ErrInvalid):
		return errors.Join(ErrInvalid, err)
	case errors.Is(err, summary.ErrConflict):
		return errors.Join(ErrConflict, err)
	case errors.Is(err, summary.ErrRevoked):
		return &ReasonError{Err: errors.Join(ErrConflict, err), Reason: "source_revoked"}
	default:
		return err
	}
}

func proposalSummaryCheckpoint(sid string, p *v2.SummaryProposal) summary.Checkpoint {
	c := summary.Checkpoint{
		SessionID: sid, SummaryID: p.GetSummaryId(), StrategyVersion: p.GetStrategyVersion(), SummaryRef: p.GetSummaryRef(),
		FromSeq: p.GetFromSeq(), ThroughSeq: p.GetThroughSeq(), ParentSummaryIDs: slices.Clone(p.GetParentSummaryIds()),
	}
	for _, d := range p.GetSourceDependencies() {
		c.SourceDependencies = append(c.SourceDependencies, summary.SourceVersion{
			Kind: d.GetSourceKind(), ID: d.GetSourceId(), Epoch: d.GetSourceEpoch(), VersionRef: d.GetVersionRef(),
		})
	}
	return c
}

// precheckProposalSummaries 在取得 Session 事务前检查 ByEndUser 来源。
// 同批父摘要的直接来源已包含在本批中，只需额外展开已存储的父摘要。
func (s *Service) precheckProposalSummaries(ctx context.Context, sid string, proposals []*v2.SummaryProposal) error {
	if s.RevocationChecker == nil || len(proposals) == 0 {
		return nil
	}
	if s.Summaries == nil || s.Store == nil || s.Store.Log == nil {
		return ErrExecutionConfiguration
	}
	if pg.CheckPool(ctx, nil) != nil {
		return fmt.Errorf("%w: summary revocations require a transaction-free context", ErrExecutionConfiguration)
	}
	incoming := make(map[string]bool, len(proposals))
	for _, p := range proposals {
		incoming[p.GetSummaryId()] = true
	}
	batch := summary.Checkpoint{SessionID: sid}
	for _, p := range proposals {
		c := proposalSummaryCheckpoint(sid, p)
		if err := c.Validate(); err != nil {
			return executionSummaryError(err)
		}
		batch.SourceDependencies = append(batch.SourceDependencies, c.SourceDependencies...)
		for _, id := range c.ParentSummaryIDs {
			if !incoming[id] {
				batch.ParentSummaryIDs = append(batch.ParentSummaryIDs, id)
			}
		}
	}
	sources, err := summary.Sources(ctx, s.Summaries, batch)
	if err != nil {
		return executionSummaryError(err)
	}
	if len(sources) == 0 {
		return nil
	}
	// 归属在创建事件中不可变。读取首条事件即可，预查无需加载或写入投影快照。
	events, err := s.Store.Log.Read(ctx, sid, 0, 1)
	if err != nil {
		return err
	}
	if len(events) == 0 || events[0].GetSessionCreated() == nil {
		return ErrNotFound
	}
	created := events[0].GetSessionCreated()
	return executionSummaryError(summary.CheckSources(ctx, s.RevocationChecker, created.GetBusinessLine(), created.GetEndUser(), sources))
}

func (s *Service) recordProposalSummaries(ctx context.Context, store summary.Store, st *session.State, exec *session.Execution,
	proposals []*v2.SummaryProposal) ([]*v2.Event, []publishedSummary, error) {
	if len(proposals) == 0 {
		return nil, nil, nil
	}
	if store == nil || s.Summaries == nil {
		return nil, nil, ErrExecutionConfiguration
	}
	if err := s.checkExecutionDeletion(ctx, st.SessionID); err != nil {
		return nil, nil, err
	}
	byID := make(map[string]summary.Checkpoint, len(proposals))
	for _, p := range proposals {
		c := proposalSummaryCheckpoint(st.SessionID, p)
		c.ExecID, c.BizVersion = exec.ExecID, exec.BizVersion
		if _, exists := byID[c.SummaryID]; exists || c.ThroughSeq > st.Seq || c.Validate() != nil {
			return nil, nil, ErrInvalid
		}
		if err := s.checkExecutionArtifact(ctx, st.SessionID, c.SummaryRef); err != nil {
			return nil, nil, err
		}
		byID[c.SummaryID] = c
	}
	bl, eu := st.Created.GetBusinessLine(), st.Created.GetEndUser()
	visiting := make(map[string]bool, len(byID))
	var events []*v2.Event
	var published []publishedSummary
	var record func(string) error
	record = func(id string) error {
		c, exists := byID[id]
		if !exists {
			return nil
		}
		if visiting[id] {
			return summary.ErrInvalid
		}
		visiting[id] = true
		for _, parent := range c.ParentSummaryIDs {
			if err := record(parent); err != nil {
				return err
			}
		}
		var sources []summary.SourceVersion
		if s.RevocationChecker != nil {
			var err error
			sources, err = summary.Sources(ctx, store, c)
			if err != nil {
				return err
			}
		}
		if err := store.Record(ctx, c); err != nil {
			return err
		}
		delete(byID, id)
		published = append(published, publishedSummary{checkpoint: c, sources: sources, bl: bl, eu: eu})
		events = append(events, &v2.Event{
			Envelope: executionEnvelope(st, exec),
			Payload:  &v2.Event_SummaryCheckpointRecorded{SummaryCheckpointRecorded: &v2.SummaryCheckpointRecorded{Summary: summaryMeta(c)}},
		})
		return nil
	}
	for _, p := range proposals {
		if err := record(p.GetSummaryId()); err != nil {
			return nil, nil, executionSummaryError(err)
		}
	}
	return events, published, nil
}

func (s *Service) recheckProposalSummaries(ctx context.Context, sid, receiptID, digest string, published []publishedSummary, writeErr error) error {
	if writeErr != nil {
		// 回包丢失时用同事务的回执区分已提交与已回滚，避免使另一个提案的同名摘要失效。
		committed, err := lookupProposal(ctx, s.ProposalReceipts, sid, receiptID, digest)
		if err != nil || committed == nil {
			return errors.Join(writeErr, err)
		}
	}
	for _, item := range published {
		writeErr = errors.Join(writeErr, executionSummaryError(summary.RecheckSources(ctx, s.Summaries, s.RevocationChecker,
			item.bl, item.eu, item.checkpoint, item.sources)))
	}
	return writeErr
}
