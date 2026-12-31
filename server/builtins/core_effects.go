package builtins

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// wrapCoreStores exposes built-in stores directly through storage.CoreStores.
// All 11 core stores share identical Go types via spi/storage aliases, so only
// EffectStore and SessionTxManager need thin conformance wrappers.
func wrapCoreStores(stores wiring.Stores, clk clock.Clock) storage.CoreStores {
	return storage.CoreStores{
		Log:          stores.Log,
		Waking:       stores.Waking,
		Queue:        stores.Queue,
		Deletions:    stores.Deletions,
		Outbox:       stores.Outbox,
		Effects:      coreEffects{effects: stores.Effects, proposals: stores.ProposalReceipts},
		SessionTx:    coreSessionTx{stores: stores, clk: clk},
		Index:        stores.Index,
		ArtifactMeta: stores.ArtifactMeta,
		InputIndex:   stores.InputAcceptances,
		Interactions: stores.Interactions,
		Snapshots:    stores.Snapshots,
		JanitorQueue: stores.JanitorQueue,
	}
}

type coreEffects struct {
	effects   effect.Effects
	proposals effect.ProposalReceipts
}

func (e coreEffects) CreateEffect(ctx context.Context, rec storage.EffectRecord) error {
	stage := effect.DispatchStage(rec.DispatchStage)
	if stage == "" {
		stage = effect.Ready
	}
	paramsHash := rec.ParamsSHA256
	if paramsHash == "" {
		paramsHash = strings.Repeat("a", 64)
	}
	projHash := rec.ProjectionSHA256
	if projHash == "" {
		projHash = strings.Repeat("b", 64)
	}
	payload := rec.PayloadJSON
	if payload == "" {
		payload = "{}"
	}
	_, err := e.effects.Create(ctx, effect.Effect{
		Key:                   effect.Key{SessionID: rec.SessionID, EffectID: rec.EffectID},
		ExecID:                rec.ExecID,
		AdapterID:             rec.AdapterID,
		CapabilityID:          rec.CapabilityID,
		CapabilityVersion:     rec.CapabilityVersion,
		Recipient:             rec.Recipient,
		Resource:              rec.Resource,
		DispatchStage:         stage,
		ParamsSHA256:          paramsHash,
		ProjectionSHA256:      projHash,
		ReconcileUntil:        rec.ReconcileUntil,
		ParamsJSON:            payload,
		SafetyProjectionProto: "projection",
	})
	return err
}

func (e coreEffects) GetEffect(ctx context.Context, sessionID, effectID string) (storage.EffectRecord, error) {
	got, err := e.effects.Get(ctx, effect.Key{SessionID: sessionID, EffectID: effectID})
	if err != nil {
		return storage.EffectRecord{}, err
	}
	return storage.EffectRecord{
		SessionID:         got.SessionID,
		EffectID:          got.EffectID,
		ExecID:            got.ExecID,
		AdapterID:         got.AdapterID,
		CapabilityID:      got.CapabilityID,
		CapabilityVersion: got.CapabilityVersion,
		Recipient:         got.Recipient,
		Resource:          got.Resource,
		DispatchStage:     string(got.DispatchStage),
		ParamsSHA256:      got.ParamsSHA256,
		ProjectionSHA256:  got.ProjectionSHA256,
		ReconcileUntil:    got.ReconcileUntil,
		PayloadJSON:       got.ParamsJSON,
	}, nil
}

func (e coreEffects) UpdateEffectStage(ctx context.Context, sessionID, effectID, stage string) error {
	key := effect.Key{SessionID: sessionID, EffectID: effectID}
	switch effect.DispatchStage(stage) {
	case effect.DispatchStarted:
		got, err := e.effects.Get(ctx, key)
		if err != nil {
			return err
		}
		if got.AdapterID == effect.OutputAdapterID {
			_, err = e.effects.CompleteOutput(ctx, got, effect.VerifiedApproval{}, "receipt-"+effectID)
			return err
		}
		_, err = e.effects.MarkDispatchStarted(ctx, key, effect.Dispatch{ReconcileAt: got.ReconcileUntil})
		return err
	default:
		return storage.ErrInvalid
	}
}

func (e coreEffects) RecordProposal(ctx context.Context, rec storage.ProposalRecord) error {
	digest := rec.ProposalDigest
	if digest == "" {
		digest = strings.Repeat("c", 64)
	}
	seq := rec.AcceptedSeq
	if seq <= 0 {
		seq = 1
	}
	raw := json.RawMessage(rec.ResultJSON)
	if len(raw) == 0 {
		raw = json.RawMessage(`{}`)
	}
	_, err := e.proposals.PutProposalReceipt(ctx, effect.ProposalReceipt{
		SessionID:      rec.SessionID,
		ProposalID:     rec.ProposalID,
		ProposalDigest: digest,
		AcceptedSeq:    seq,
		ResultJSON:     raw,
	})
	return err
}

func (e coreEffects) GetProposal(ctx context.Context, sessionID, proposalID string) (storage.ProposalRecord, error) {
	got, err := e.proposals.GetProposalReceipt(ctx, sessionID, proposalID)
	if err != nil {
		return storage.ProposalRecord{}, err
	}
	return storage.ProposalRecord{
		SessionID:      got.SessionID,
		ProposalID:     got.ProposalID,
		ProposalDigest: got.ProposalDigest,
		AcceptedSeq:    got.AcceptedSeq,
		ResultJSON:     []byte(got.ResultJSON),
	}, nil
}

func (e coreEffects) DeleteSession(ctx context.Context, sessionID string) error {
	if err := e.effects.DeleteSession(ctx, sessionID); err != nil {
		return err
	}
	return e.proposals.DeleteSession(ctx, sessionID)
}

type coreSessionTx struct {
	stores wiring.Stores
	clk    clock.Clock
}

func (m coreSessionTx) RunSessionTx(ctx context.Context, scope storage.Scope, fn func(ctx context.Context, tx storage.TxStores) error) error {
	base := &session.Store{Clock: m.clk, IDs: ids.Random()}
	execTx := m.stores.BuildExecutionTx(base)
	if execTx == nil {
		return storage.ErrUnsupported
	}
	return execTx(ctx, scope, func(txCtx context.Context, exec service.ExecutionStores) error {
		return fn(txCtx, storage.TxStores{
			Log:          exec.Store.Log,
			Waking:       exec.Store.Waking,
			Effects:      coreEffects{effects: exec.Effects, proposals: exec.Proposals},
			Deletions:    exec.Store.Deletions,
			Interactions: exec.Interactions,
		})
	})
}

type funcClock struct {
	now func() time.Time
}

func (f funcClock) Now() time.Time {
	if f.now != nil {
		return f.now()
	}
	return time.Now()
}

func clockFromOpenOptions(opts storage.OpenOptions) clock.Clock {
	if opts.Now != nil {
		return funcClock{now: opts.Now}
	}
	return clock.Real{}
}
