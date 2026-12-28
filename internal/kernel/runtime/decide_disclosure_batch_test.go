package runtime

import (
	"context"
	"sync/atomic"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func TestAuthorizeDecideRequestBatchesInlineEffectResults(t *testing.T) {
	const sid = "ses_v1_000_000_batch"
	st := &session.State{
		SessionID: sid,
		Created:   &v2.SessionCreated{BusinessLine: "bl", EndUser: "u1", Target: &v2.TargetRef{TargetId: "a", Version: "1"}},
		Target:    &v2.TargetRef{TargetId: "a", Version: "1"},
	}
	makeReq := func(refs ...string) *v2.DecideRequest {
		req := &v2.DecideRequest{SessionId: sid}
		for _, ref := range refs {
			req.EffectResults = append(req.EffectResults, &v2.EffectResultView{
				EvidenceRef: ref,
				InlineBody:  &v2.EffectResultBody{},
			})
		}
		return req
	}

	var calls atomic.Int32
	eval := &policy.Evaluator{
		ArtifactBlocked: func(_ context.Context, gotSID, id string) (*artifact.Meta, error) {
			calls.Add(1)
			return &artifact.Meta{SessionID: gotSID, ID: id}, nil
		},
	}
	req := makeReq("artifact://art_v1_000_000_1", "artifact://art_v1_000_000_2", "artifact://art_v1_000_000_3")
	if err := AuthorizeDecideRequest(t.Context(), st, req, eval, nil); err != nil {
		t.Fatal(err)
	}
	// 快路径仅一次批量评估：3 个工件各查 1 次，而不是base + 3 次逐项重查。
	if got := calls.Load(); got != 3 {
		t.Fatalf("artifact checks = %d, want 3 (single batched authorization)", got)
	}
	for _, view := range req.GetEffectResults() {
		if view.GetInlineBody() == nil || view.GetInlineOmitted() {
			t.Fatalf("expected inline body kept for %s", view.GetEvidenceRef())
		}
	}

	// 其中一个工件被封读时，必须回退到逐项裁决并仅省略被拒项。
	const blockedID = "art_v1_000_000_2"
	eval.ArtifactBlocked = func(_ context.Context, gotSID, id string) (*artifact.Meta, error) {
		if id == blockedID {
			return nil, artifact.ErrNotFound
		}
		return &artifact.Meta{SessionID: gotSID, ID: id}, nil
	}
	req2 := makeReq("artifact://art_v1_000_000_1", "artifact://"+blockedID, "artifact://art_v1_000_000_3")
	if err := AuthorizeDecideRequest(t.Context(), st, req2, eval, nil); err != nil {
		t.Fatal(err)
	}
	if req2.EffectResults[0].GetInlineBody() == nil || req2.EffectResults[2].GetInlineBody() == nil {
		t.Fatal("allowed inline effect results were wrongly redacted")
	}
	if req2.EffectResults[1].GetInlineBody() != nil || !req2.EffectResults[1].GetInlineOmitted() {
		t.Fatal("blocked inline effect result was not redacted")
	}
}
