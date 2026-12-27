package wiring_test

import (
	"context"
	"errors"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type afterLookup struct {
	effect.ProposalReceipts
	change func()
}

func (r afterLookup) GetProposalReceipt(ctx context.Context, sid, id string) (effect.ProposalReceipt, error) {
	row, err := r.ProposalReceipts.GetProposalReceipt(ctx, sid, id)
	r.change()
	return row, err
}

type conflictRisk func(policy.DisclosureRequest) policy.DisclosureDecision

func (f conflictRisk) TightenDisclosure(_ context.Context, r policy.DisclosureRequest, _ policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	return f(r), nil
}

func TestConflictChecksAuthorityBeforeReturningFacts(t *testing.T) {
	for _, phase := range []string{"preflight", "transaction"} {
		for _, change := range []string{"deleted", "offline", "denied", "deleted_by_hook", "advanced", "allowed"} {
			t.Run(phase+"/"+change, func(t *testing.T) {
				ctx := t.Context()
				k, st, offline, erase := foreignOwnerProjection(t, "memory")
				p := projectionProposal(st)
				p.Control.Kind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE
				appendInput := func() {
					if err := k.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{
						ExecId: "exec", Steered: true, Input: model.TextBlocks("private-input"),
					}}}); err != nil {
						t.Fatal(err)
					}
				}
				appendInput()
				var checked, changed bool
				mutate := func() {
					changed = true
					switch change {
					case "deleted":
						erase()
					case "offline":
						offline.Store(true)
					}
				}
				if phase == "transaction" {
					tx := k.Service.ExecutionTransaction
					k.Service.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
						err := tx(ctx, scope, fn)
						mutate()
						return err
					}
				} else {
					p.Intents = []*v2.EffectIntent{{IntentId: "send", Kind: v2.EffectKind_EFFECT_KIND_OUTPUT}}
					k.Service.ProposalReceipts = afterLookup{k.Service.ProposalReceipts, mutate}
				}
				k.Service.Policy.Hooks = []policy.RiskHook{conflictRisk(func(r policy.DisclosureRequest) policy.DisclosureDecision {
					if r.Exit == policy.ExitExternalLoop {
						checked = true
						switch change {
						case "denied":
							return policy.DisclosureDecision{Decision: policy.Deny}
						case "deleted_by_hook":
							erase()
						case "advanced":
							appendInput()
						}
					}
					return policy.DisclosureDecision{Decision: policy.Allow}
				})}
				res, err := k.Service.SubmitProposal(ctx, st.SessionID, p, nil)
				if !changed {
					t.Fatal("did not observe conflict path")
				}
				want := service.ErrConflict
				switch change {
				case "denied":
					want = policy.ErrDenied
				case "deleted", "deleted_by_hook":
					want = session.ErrGone
				case "offline":
					want = shard.ErrUnavailable
				}
				if !errors.Is(err, want) || (change != "allowed" && res != nil) || (change == "allowed" && (!checked || len(res.GetNewFacts()) != 1)) {
					t.Fatalf("checked=%t response=%t facts=%d error=%v", checked, res != nil, len(res.GetNewFacts()), err)
				}
			})
		}
	}
}
