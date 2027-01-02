package service_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/memstore"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type outputReview func() bool

func (f outputReview) Evaluate(context.Context, spipolicy.Request, spipolicy.Decision) (spipolicy.Decision, error) {
	return spipolicy.Decision{Allow: f()}, nil
}

func TestOutputAuthorizationRace(t *testing.T) {
	for _, tc := range []struct {
		name                             string
		want                             error
		delivered, blocked, transactions int
	}{
		{name: "next input", delivered: 1, transactions: 2},
		{name: "attachment and new input", want: service.ErrConflict, transactions: 1},
		{name: "continuous input", want: service.ErrConflict, transactions: 2},
		{name: "withdrawn during review", blocked: 1, transactions: 1},
		{name: "withdrawn after new input", blocked: 1, transactions: 2},
		{name: "ledger changed during review", want: service.ErrConflict, transactions: 1},
		{name: "ledger changed before commit", want: service.ErrConflict, transactions: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			s, sid, _ := executionService(t)
			denied := false
			s.ResolveEffect = func(context.Context, *session.State, *v1.EffectIntent) (service.EffectPolicy, error) {
				if denied {
					return service.EffectPolicy{}, policy.ErrDenied
				}
				return service.EffectPolicy{AdapterID: effect.OutputAdapterID, AllowWithoutApproval: true, LocalDestination: true,
					Capability:     &v1.AdapterCapabilitySpec{CapabilityId: "output", CapabilityVersion: "1", CanonicalizerVersion: "jcs"},
					ReconcileUntil: s.Store.Clock.Now().Add(time.Hour)}, nil
			}
			params := []byte(`{"text":"ok"}`)
			var refs []string
			if tc.name == "attachment and new input" {
				arts := &artifact.Service{Meta: memstore.New(memstore.Options{}).CoreStores().ArtifactMeta, Blobs: artifact.NewMemBlobs(),
					IDs: s.Store.IDs, Clock: s.Store.Clock, Deletions: s.Deletions}
				s.Artifacts = arts
				s.EffectApproval.Artifacts = arts.Meta
				meta, err := arts.Put(ctx, sid, "file.txt", "text/plain", strings.NewReader("ok"))
				requireInteractionError(t, err, nil)
				refs = []string{artifact.URI(meta.ID)}
				params = []byte(`{"text":"ok","file":"` + refs[0] + `"}`)
			}
			hash, err := jcs.ParamsSHA256(params)
			requireInteractionError(t, err, nil)
			p := baseProposal()
			p.Control.Kind = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE
			p.Intents = []*v1.EffectIntent{{
				IntentId: "out", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, Recipient: "user", Resource: "reply", ParamsJson: params, ArtifactRefs: refs,
				SafetyProjection: &v1.SafetyProjection{Recipient: "user", PayloadSha256: hash, Texts: []string{"ok"}, ArtifactRefs: refs},
			}}
			resp, err := s.SubmitProposal(ctx, sid, p, nil)
			requireInteractionError(t, err, nil)
			key := effect.Key{SessionID: sid, EffectID: resp.GetEffectIdsByIntent()["out"]}
			reviews, transactions := 0, 0
			changeLedger := func() {
				t.Helper()
				_, err := s.Effects.BumpAuthorizationEpoch(ctx, key)
				requireInteractionError(t, err, nil)
			}
			var artCheck policy.ArtifactCheck
			if s.Artifacts != nil {
				artCheck = s.Artifacts.Stat
			}
			s.Policy = &policy.Evaluator{
				ArtifactBlocked: artCheck,
				External: outputReview(func() bool {
					reviews++
					switch tc.name {
					case "withdrawn during review":
						denied = true
						return false
					case "ledger changed during review":
						changeLedger()
					}
					return true
				}),
			}
			// 在事务开始前精确插入并发写，避免用睡眠碰运气。
			run := s.SessionTx
			s.SessionTx = storage.SessionTxFunc(func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
				transactions++
				switch tc.name {
				case "ledger changed before commit":
					changeLedger()
				case "next input", "attachment and new input", "continuous input", "withdrawn after new input":
					if transactions == 1 || tc.name == "continuous input" {
						st, err := s.Load(ctx, scope.SessionID)
						requireInteractionError(t, err, nil)
						id := "new" + strconv.Itoa(transactions)
						err = s.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{InputId: id, ExecId: id}}})
						requireInteractionError(t, err, nil)
						denied = tc.name == "withdrawn after new input"
					}
				}
				return run.Transact(ctx, scope, fn)
			})
			err = s.DeliverOutputEffect(ctx, sid, key.EffectID)
			if !errors.Is(err, tc.want) || reviews < 1 || transactions != tc.transactions {
				t.Fatalf("err=%v reviews=%d transactions=%d", err, reviews, transactions)
			}
			events, err := s.Store.Log.Read(ctx, sid, 0, 0)
			requireInteractionError(t, err, nil)
			delivered, blocked := 0, 0
			for _, ev := range events {
				if ev.GetEffectDispatched().GetOutput() != nil {
					delivered++
				}
				if ev.GetEffectCancelRequested().GetKind() == v1.EffectKind_EFFECT_KIND_OUTPUT {
					blocked++
				}
			}
			row, err := s.Effects.Get(ctx, key)
			requireInteractionError(t, err, nil)
			if delivered != tc.delivered || blocked != tc.blocked || row.DeliveryNo != int64(tc.delivered) {
				t.Fatalf("delivered=%d blocked=%d ledger deliveries=%d", delivered, blocked, row.DeliveryNo)
			}
		})
	}
}
