package stdloop

import (
	"context"
	"errors"
	"slices"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/model"
	"yanshi/internal/runtime/decisionstep"
)

// SummaryIO 对接受管摘要读取与发布。Publish 绑定区间的来源版本与父摘要，返回供 L0 校验的元数据。
type SummaryIO interface {
	Read(context.Context, string, string) ([]byte, error)
	Publish(context.Context, *v1.DecideRequest, string, uint64, []byte) (*v1.SummaryProposal, error)
}

func (l Loop) applyValidSummary(ctx context.Context, step *decisionstep.Step) error {
	var latest *v1.SummaryCheckpointMeta
	for _, s := range step.Request.GetValidSummaries() {
		if s.GetBizVersion() == step.Request.GetBizVersion() && s.GetStrategyVersion() == snapshotVersion &&
			s.GetSummaryRef() != "" && s.GetFromSeq() > 0 && s.GetThroughSeq() >= s.GetFromSeq() &&
			canCut(*step, s.GetThroughSeq()) &&
			(s.GetThroughSeq() > latest.GetThroughSeq() || (s.GetThroughSeq() == latest.GetThroughSeq() && s.GetSummaryId() < latest.GetSummaryId())) {
			latest = s
		}
	}
	if latest == nil || latest.GetThroughSeq() <= step.Compaction.GetThroughSeq() {
		return nil
	}
	if l.Summaries == nil {
		return errors.New("standard loop summary reader is unavailable")
	}
	data, err := l.Summaries.Read(ctx, step.Request.GetSessionId(), latest.GetSummaryRef())
	if err != nil {
		return err
	}
	step.Compaction = &v1.ContextCompacted{ThroughSeq: latest.GetThroughSeq(), Summary: model.TextBlocks(string(data))}
	view := proto.CloneOf(step.Request)
	view.NewFacts = slices.DeleteFunc(view.NewFacts, func(f *v1.Event) bool {
		return f.GetSeq() != 0 && f.GetSeq() <= latest.GetThroughSeq()
	})
	step.Request = view
	return nil
}

func (l Loop) summarize(ctx context.Context, req *v1.DecideRequest, step decisionstep.Step, plan decisionstep.Plan) (*v1.Proposal, error) {
	provider := l.provider(step)
	if l.Summaries == nil || provider == nil {
		return nil, errors.New("standard loop summary service is unavailable")
	}
	through := plan.CompactThrough
	view := proto.CloneOf(step.Request)
	view.NewFacts = slices.DeleteFunc(view.NewFacts, func(f *v1.Event) bool { return f.GetSeq() > through })
	step.Request = view
	m := step.Context.SummaryModel
	if m == "" {
		m = plan.Request.Model
	}
	if !slices.Contains(req.GetAllowedModels(), m) {
		return nil, errors.New("summary model is not allowed")
	}
	modelReq := &model.Request{Model: m, System: plan.Request.System, Tools: plan.Request.Tools, Messages: transcript(step)}
	decisionstep.HideSourceBindings(modelReq.Messages)
	prompts := SummaryPrompts(step.Context.Window / 16)
	if plan.UsePrefix {
		modelReq.Messages = append(modelReq.Messages, model.Message{Role: model.RoleUser, Content: model.TextBlocks(prompts.Prefix)})
	} else {
		modelReq.System, modelReq.Tools = prompts.Text, nil
	}
	answer, err := provider.Generate(ctx, modelReq, nil)
	if err != nil {
		return nil, err
	}
	if err := decisionstep.ValidateSummary(answer); err != nil {
		return nil, err
	}
	p := newProposal(req, false)
	p.Control.Kind = v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_CONTINUE
	p.Barrier = v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY
	p.ConsumedSeq = req.GetConsumedSeq()
	p.NewExactSnapshot, p.NewExactSnapshotArtifactRef, p.BizStateVersion = req.GetExactSnapshot(), req.GetExactSnapshotArtifactRef(), req.GetBizStateVersion()
	record, err := l.Summaries.Publish(ctx, req, p.GetProposalId(), through, []byte(model.Text(answer.Content)))
	if err != nil {
		return nil, err
	}
	if record.GetThroughSeq() != through || record.GetStrategyVersion() != snapshotVersion || record.GetSummaryId() == "" || record.GetSummaryRef() == "" {
		return nil, errors.New("summary publisher returned invalid metadata")
	}
	p.Summaries = []*v1.SummaryProposal{record}
	return p, nil
}
