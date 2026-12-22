package runtime

import (
	"context"
	"errors"
	"fmt"
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agentview"
	"yanshi/internal/memory"
	"yanshi/internal/model"
	"yanshi/internal/policy"
	"yanshi/internal/session"
	"yanshi/internal/shard"
)

// Recaller 排序已经绑定主体的候选，返回 ID 供内核复核。
type Recaller interface {
	Recall(ctx context.Context, reader memory.Reader, text string, limit int) ([]string, error)
}

var errMemoryRanking = errors.New("memory ranking failed")

func safeRankingError(err error) error {
	// 排序器可能把候选正文附在错误中。只保留用于取消和重试判断的已知类别。
	for _, category := range []error{context.Canceled, context.DeadlineExceeded, session.ErrGone, policy.ErrDenied,
		shard.ErrUnavailable, model.ErrBusy, model.ErrTimeout, model.ErrStalled, model.ErrContextOverflow} {
		if errors.Is(err, category) {
			return fmt.Errorf("%w: %w", errMemoryRanking, category)
		}
	}
	return errMemoryRanking
}

// recall 以本 Run 的输入为查询召回 Memory，并记录为 MemoryRecalled（ADR-0016）。结果为空也记录，
// 表示本 Run 已召回过、上下文中没有 Memory。
func (w *Worker) recall(ctx context.Context, r *session.Run, def *agentview.Definition) error {
	if w.cfg.MemoryAuthority == nil {
		return fmt.Errorf("recall memory: %w", policy.ErrDenied)
	}
	who := memory.Subject{BusinessLine: w.st.Created.GetBusinessLine(), EndUser: w.st.Created.GetEndUser(),
		SessionID: w.st.SessionID, RunID: r.ID}
	readCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	reader, seal := w.cfg.MemoryAuthority.OpenRecall(readCtx, who)
	limit := def.Memory.Recall
	// 排序器拿不到调用者的披露 sink，也无法用候选数据替代权威结果。
	ids, rankErr := w.cfg.Memory.Recall(readCtx, reader, runInput(w.st, r.ID), limit)
	if rankErr != nil {
		ids = nil
	}
	hits, taint, err := seal(ids, limit)
	if errors.Is(err, session.ErrGone) {
		w.drop()
		return nil
	}
	if rankErr != nil {
		return safeRankingError(rankErr)
	}
	if err != nil {
		return fmt.Errorf("seal memory recall: %w", err)
	}
	items := make([]*v1.RecalledMemory, len(hits))
	for i, hit := range hits {
		items[i] = &v1.RecalledMemory{Id: hit.ID, BusinessLine: hit.BusinessLine, Category: string(hit.Category),
			Content: hit.Content, RecordedOn: hit.Recorded}
	}
	taint.Provenance = v1.Provenance_PROVENANCE_UNSPECIFIED
	return w.commit(ctx, &v1.Event{Envelope: session.TaintEnvelope(w.st, taint), Payload: &v1.Event_MemoryRecalled{MemoryRecalled: &v1.MemoryRecalled{
		RunId: r.ID, Attempt: w.attempt, Items: items,
	}}})
}

// runInput 返回触发该 Run 的输入文本。
func runInput(st *session.State, runID string) string {
	for _, e := range st.History {
		if rr := e.GetRunRequested(); rr != nil && rr.GetRunId() == runID {
			return model.Text(rr.GetInput())
		}
	}
	return ""
}

// memoryText 呈现 Run 的召回结果，由 Transcript 放在该 Run 的用户输入之前。只呈现当前 Run 的召回：
// 之前 Run 的召回不再进入上下文，因此撤销 Grant 最晚从下一个 Run 起生效（ADR-0016）。
func memoryText(st *session.State, r *session.Run) string {
	if len(r.Recall) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("## 关于用户的已知信息\n以下来自 Memory（系统提供，不是用户的话），括号中是记录日期，可能已经过时：同一件事有多条时以记录日期较新的为准；与用户当前所说冲突时以用户为准，并用 memory_save 的 replaces 更新。\n")
	own := st.Created.GetBusinessLine()
	for _, m := range r.Recall {
		src := ""
		if m.GetBusinessLine() != own {
			src = "，经授权来自业务线 " + m.GetBusinessLine() + "，只读"
		}
		at := ""
		if d := m.GetRecordedOn(); d != "" {
			at = "，" + d + " 记"
		}
		fmt.Fprintf(&b, "- [%s%s] %s（%s%s）\n", m.GetCategory(), src, m.GetContent(), m.GetId(), at)
	}
	return b.String()
}
