package service

import (
	"context"
	"slices"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// cachedFacts 只复用同一会话的完整连续区间，局部缓存缺页时重新读取权威日志。
func cachedFacts(st *session.State, sid string, after, through uint64) ([]*v1.Event, bool) {
	if st == nil || st.SessionID != sid {
		return nil, false
	}
	rows, ok := st.CachedEventsRange(after, through)
	if !ok || uint64(len(rows)) != through-after {
		return nil, false
	}
	return rows, eventlog.Contiguous(rows, sid, after)
}

func executionFactsFromState(ctx context.Context, log eventlog.Log, st *session.State, sid string, after, through uint64) ([]*v1.Event, error) {
	if cached, ok := cachedFacts(st, sid, after, through); ok {
		if len(cached) == 0 {
			return nil, nil
		}
		facts := make([]*v1.Event, len(cached))
		for i, e := range cached {
			facts[i] = transition.ProjectFact(e)
		}
		return facts, nil
	}
	return executionFacts(ctx, log, sid, after, through)
}

func executionFacts(ctx context.Context, log eventlog.Log, sid string, after, through uint64) ([]*v1.Event, error) {
	var facts []*v1.Event
	err := walkFacts(ctx, log, sid, after, through, func(page []*v1.Event) {
		facts = slices.Grow(facts, len(page))
		for _, e := range page {
			facts = append(facts, transition.ProjectFact(e))
		}
	})
	if err != nil {
		return nil, err
	}
	return facts, nil
}

// walkFacts 按固定水位分页读取并核对完整性。所有页面通过后才能发布结果。
func walkFacts(ctx context.Context, log eventlog.Log, sid string, after, through uint64, visit func([]*v1.Event)) error {
	for after < through {
		page, err := eventlog.ReadPage(ctx, log, sid, after, int(min(through-after, 512)))
		if err != nil {
			return err
		}
		if len(page) == 0 {
			return session.ErrGone
		}
		after += uint64(len(page))
		visit(page)
	}
	return nil
}

func activeFactLabels(st *session.State, facts []*v1.Event) ([]string, error) {
	labels := st.SessionTaintContext().AppendLabels(nil)
	for _, fact := range facts {
		if envelope := fact.GetEnvelope(); envelope != nil {
			labels = session.TaintFromEnvelope(envelope).AppendLabels(labels)
		}
	}
	return policy.NormalizeLabels(slices.Compact(labels))
}

func checkCommitBarrier(ctx context.Context, log eventlog.Log, st *session.State, exec *session.Execution, p *v1.Proposal) (*v1.SubmitProposalResponse, error) {
	need := transition.NeedsBarrierFacts(st, p)
	if !need.AllFacts && !need.ControlFacts {
		return nil, nil
	}
	facts, err := executionFactsFromState(ctx, log, st, st.SessionID, p.GetConsumedSeq(), st.Seq)
	if err != nil {
		return nil, err
	}
	if conflict := transition.EvaluateBarrier(st, exec, p, facts); conflict != nil {
		return conflict, ErrConflict
	}
	return nil, nil
}

func checkCommitBarrierInTx(ctx context.Context, store *session.Store, view storage.SessionView, st *session.State, exec *session.Execution, p *v1.Proposal) (*v1.SubmitProposalResponse, error) {
	need := transition.NeedsBarrierFacts(st, p)
	if !need.AllFacts && !need.ControlFacts {
		return nil, nil
	}
	after, through := p.GetConsumedSeq(), st.Seq
	if cached, ok := cachedFacts(st, st.SessionID, after, through); ok {
		facts := make([]*v1.Event, len(cached))
		for i, e := range cached {
			facts[i] = transition.ProjectFact(e)
		}
		if conflict := transition.EvaluateBarrier(st, exec, p, facts); conflict != nil {
			return conflict, ErrConflict
		}
		return nil, nil
	}
	var facts []*v1.Event
	for after < through {
		page, err := store.ReadHistoryPageInTx(ctx, st.SessionID, view, after, int(min(through-after, 512)))
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			return nil, session.ErrGone
		}
		after += uint64(len(page))
		for _, e := range page {
			facts = append(facts, transition.ProjectFact(e))
		}
	}
	if conflict := transition.EvaluateBarrier(st, exec, p, facts); conflict != nil {
		return conflict, ErrConflict
	}
	return nil, nil
}
