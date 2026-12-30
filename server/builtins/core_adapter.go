package builtins

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func mapKernelStorageError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, eventlog.ErrConflict), errors.Is(err, effect.ErrConflict):
		return errors.Join(storage.ErrConflict, err)
	case errors.Is(err, eventlog.ErrGone), errors.Is(err, lifecycle.ErrGone), errors.Is(err, effect.ErrDeleted), errors.Is(err, session.ErrGone):
		return errors.Join(storage.ErrGone, err)
	case errors.Is(err, workqueue.ErrEmpty):
		return errors.Join(storage.ErrEmpty, err)
	case errors.Is(err, workqueue.ErrFull):
		return errors.Join(storage.ErrFull, err)
	case errors.Is(err, workqueue.ErrLeaseLost):
		return errors.Join(storage.ErrLeaseLost, err)
	case errors.Is(err, effect.ErrNotFound), errors.Is(err, lifecycle.ErrNotFound), errors.Is(err, artifact.ErrNotFound):
		return errors.Join(storage.ErrNotFound, err)
	case errors.Is(err, inputindex.ErrNotReady), errors.Is(err, interaction.ErrNotReady):
		return errors.Join(storage.ErrNotReady, err)
	case errors.Is(err, inputindex.ErrGap), errors.Is(err, interaction.ErrGap):
		return errors.Join(storage.ErrGap, err)
	case errors.Is(err, effect.ErrInvalid), errors.Is(err, outbox.ErrInvalid):
		return errors.Join(storage.ErrInvalid, err)
	case errors.Is(err, outbox.ErrEpoch):
		return errors.Join(storage.ErrEpoch, err)
	case errors.Is(err, shard.ErrSlotFenced):
		return errors.Join(storage.ErrSlotFenced, err)
	case errors.Is(err, shard.ErrUnavailable):
		return errors.Join(storage.ErrUnavailable, err)
	default:
		return err
	}
}

func toKernelScope(s storage.Scope) lifecycle.Scope {
	return lifecycle.Scope{
		SessionID:    s.SessionID,
		EndUser:      s.EndUser,
		BusinessLine: s.BusinessLine,
	}
}

func toKernelEnvelopes(envs []storage.OutboxEnvelope) []outbox.Envelope {
	if len(envs) == 0 {
		return nil
	}
	out := make([]outbox.Envelope, len(envs))
	for i, e := range envs {
		id := e.EnvelopeID
		if id == "" {
			id = outbox.ID(e.SessionID, e.Seq, outbox.Kind(e.Kind))
		}
		out[i] = outbox.Envelope{
			EnvelopeID:        id,
			BusinessLine:      e.BusinessLine,
			EndUser:           e.EndUser,
			SessionID:         e.SessionID,
			Seq:               e.Seq,
			Kind:              outbox.Kind(e.Kind),
			ExecID:            e.ExecID,
			CallID:            e.CallID,
			TargetID:          e.TargetID,
			TargetVersion:     e.TargetVersion,
			Reason:            e.Reason,
			DeletionRequestID: e.DeletionRequestID,
			ProposalID:        e.ProposalID,
			EffectID:          e.EffectID,
		}
	}
	return out
}

func fromKernelEnvelope(e outbox.Envelope) storage.OutboxEnvelope {
	return storage.OutboxEnvelope{
		EnvelopeID:        e.EnvelopeID,
		BusinessLine:      e.BusinessLine,
		EndUser:           e.EndUser,
		SessionID:         e.SessionID,
		Seq:               e.Seq,
		Kind:              string(e.Kind),
		ExecID:            e.ExecID,
		CallID:            e.CallID,
		TargetID:          e.TargetID,
		TargetVersion:     e.TargetVersion,
		Reason:            e.Reason,
		DeletionRequestID: e.DeletionRequestID,
		ProposalID:        e.ProposalID,
		EffectID:          e.EffectID,
	}
}

func toKernelClass(c storage.WorkClass) workqueue.Class {
	return workqueue.Class{
		BusinessLine: c.BusinessLine,
		Priority:     workqueue.Priority(c.Priority),
	}
}

func fromKernelClass(c workqueue.Class) storage.WorkClass {
	return storage.WorkClass{
		BusinessLine: c.BusinessLine,
		Priority:     storage.Priority(c.Priority),
	}
}

func toKernelLease(l *storage.WorkLease) *workqueue.Lease {
	if l == nil {
		return nil
	}
	return &workqueue.Lease{
		Shard:          l.Shard,
		Sharded:        l.Sharded,
		SessionID:      l.SessionID,
		Class:          toKernelClass(l.Class),
		Holder:         l.Holder,
		Token:          l.Token,
		Expires:        l.Expires,
		Waited:         l.Waited,
		HandledThrough: l.HandledThrough,
	}
}

func fromKernelLease(l *workqueue.Lease) *storage.WorkLease {
	if l == nil {
		return nil
	}
	return &storage.WorkLease{
		Shard:          l.Shard,
		Sharded:        l.Sharded,
		SessionID:      l.SessionID,
		Class:          fromKernelClass(l.Class),
		Holder:         l.Holder,
		Token:          l.Token,
		Expires:        l.Expires,
		Waited:         l.Waited,
		HandledThrough: l.HandledThrough,
	}
}

func wrapCoreStores(s wiring.Stores, clk clock.Clock, fencer storage.ShardFencer, claims storage.ClaimStore) storage.CoreStores {
	if clk == nil {
		clk = clock.Real{}
	}
	out := storage.CoreStores{
		Log:        coreEventLog{log: s.Log},
		Waking:     coreWakingLog{waking: s.Waking},
		Queue:      coreWorkQueue{q: s.Queue},
		Deletions:  coreDeletions{d: s.Deletions, clk: clk},
		Outbox:     coreOutbox{o: s.Outbox},
		Effects:    coreEffects{effects: s.Effects, proposals: s.ProposalReceipts},
		SessionTx:  coreSessionTx{stores: s, clk: clk},
		ShardFence: fencer,
		Claims:     claims,
	}
	if s.Index != nil {
		out.Index = coreSessionIndex{idx: s.Index}
	}
	if s.ArtifactMeta != nil {
		out.ArtifactMeta = coreArtifactMeta{meta: s.ArtifactMeta}
	}
	if s.Snapshots != nil {
		out.Snapshots = coreSnapshots{snaps: s.Snapshots}
	}
	if s.InputAcceptances != nil {
		out.InputIndex = coreInputIndex{idx: s.InputAcceptances}
	}
	if s.Interactions != nil {
		out.Interactions = coreInteractionIndex{idx: s.Interactions}
	}
	if s.JanitorQueue != nil {
		out.JanitorQueue = coreWorkQueue{q: s.JanitorQueue}
	}
	if s.SandboxQueue != nil {
		out.SandboxQueue = coreWorkQueue{q: s.SandboxQueue}
	}
	return out
}

type coreEventLog struct{ log eventlog.Log }

func (l coreEventLog) Append(ctx context.Context, scope storage.Scope, expectedSeq uint64, envelopes []storage.OutboxEnvelope, events ...*v2.Event) (uint64, error) {
	head, err := l.log.Append(ctx, toKernelScope(scope), expectedSeq, toKernelEnvelopes(envelopes), events...)
	return head, mapKernelStorageError(err)
}

func (l coreEventLog) Read(ctx context.Context, sessionID string, after uint64, limit int) ([]*v2.Event, error) {
	rows, err := l.log.Read(ctx, sessionID, after, limit)
	return rows, mapKernelStorageError(err)
}

func (l coreEventLog) Wait(ctx context.Context, sessionID string, after uint64) (uint64, error) {
	head, err := l.log.Wait(ctx, sessionID, after)
	return head, mapKernelStorageError(err)
}

func (l coreEventLog) Delete(ctx context.Context, sessionID string) error {
	return mapKernelStorageError(l.log.Delete(ctx, sessionID))
}

type coreWakingLog struct{ waking eventlog.WakingLog }

func (w coreWakingLog) AppendAndEnqueue(ctx context.Context, scope storage.Scope, expectedSeq uint64, wake storage.Wake, envelopes []storage.OutboxEnvelope, events ...*v2.Event) (uint64, error) {
	kw := workqueue.Wake{
		Class: toKernelClass(wake.Class),
		Admission: workqueue.Admission{
			MaxReady:         wake.Admission.MaxReady,
			MaxActivePerUser: wake.Admission.MaxActivePerUser,
			UserTag:          workqueue.UserTag(wake.Admission.UserTag),
		},
	}
	head, err := w.waking.AppendAndEnqueue(ctx, toKernelScope(scope), expectedSeq, kw, toKernelEnvelopes(envelopes), events...)
	return head, mapKernelStorageError(err)
}

type coreWorkQueue struct{ q workqueue.Queue }

func (q coreWorkQueue) Enqueue(ctx context.Context, sessionID string, class storage.WorkClass) error {
	return mapKernelStorageError(q.q.Enqueue(ctx, sessionID, toKernelClass(class)))
}

func (q coreWorkQueue) Claim(ctx context.Context, holder string, ttl time.Duration, pool storage.WorkPool) (*storage.WorkLease, error) {
	l, err := q.q.Claim(ctx, holder, ttl, workqueue.Pool{
		SessionID:     pool.SessionID,
		BusinessLines: pool.BusinessLines,
		MinPriority:   workqueue.Priority(pool.MinPriority),
	})
	return fromKernelLease(l), mapKernelStorageError(err)
}

func (q coreWorkQueue) Renew(ctx context.Context, lease *storage.WorkLease, ttl time.Duration) error {
	kl := toKernelLease(lease)
	err := q.q.Renew(ctx, kl, ttl)
	if err == nil && kl != nil && lease != nil {
		lease.Expires = kl.Expires
	}
	return mapKernelStorageError(err)
}

func (q coreWorkQueue) Park(ctx context.Context, lease *storage.WorkLease, until time.Time) error {
	return mapKernelStorageError(q.q.Park(ctx, toKernelLease(lease), until))
}

func (q coreWorkQueue) Release(ctx context.Context, lease *storage.WorkLease, done bool) error {
	return mapKernelStorageError(q.q.Release(ctx, toKernelLease(lease), done))
}

func (q coreWorkQueue) Remove(ctx context.Context, sessionID string) error {
	return mapKernelStorageError(q.q.Remove(ctx, sessionID))
}

func (q coreWorkQueue) Depths(ctx context.Context) ([]storage.WorkDepth, error) {
	st, ok := q.q.(workqueue.Stats)
	if !ok {
		return nil, nil
	}
	depths, err := st.Depths(ctx)
	if err != nil {
		return nil, mapKernelStorageError(err)
	}
	out := make([]storage.WorkDepth, len(depths))
	for i, d := range depths {
		out[i] = storage.WorkDepth{
			Class:      fromKernelClass(d.Class),
			Ready:      d.Ready,
			OldestWait: d.OldestWait,
		}
	}
	return out, nil
}

type coreDeletions struct {
	d   lifecycle.Deletions
	clk clock.Clock
}

func (d coreDeletions) MarkDeleted(ctx context.Context, sessionID, businessLine, reason, requestID string) error {
	_, err := d.d.Mark(ctx, &lifecycle.Tombstone{
		SessionID:    sessionID,
		BusinessLine: businessLine,
		Reason:       reason,
		RequestID:    requestID,
		RequestedAt:  d.clk.Now(),
	})
	return mapKernelStorageError(err)
}

func (d coreDeletions) Deleted(ctx context.Context, sessionID string) (bool, error) {
	gone, err := lifecycle.Deleted(ctx, d.d, sessionID)
	return gone, mapKernelStorageError(err)
}

func (d coreDeletions) MarkEndUserDeleted(ctx context.Context, businessLine, endUser, reason, requestID string) error {
	_, err := d.d.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
		BusinessLine: businessLine,
		EndUser:      endUser,
		RequestID:    requestID,
		RequestedAt:  d.clk.Now(),
	})
	return mapKernelStorageError(err)
}

func (d coreDeletions) EndUserDeleted(ctx context.Context, businessLine, endUser string) (bool, error) {
	gone, err := lifecycle.EndUserDeleted(ctx, d.d, businessLine, endUser)
	return gone, mapKernelStorageError(err)
}

type coreOutbox struct{ o outbox.Store }

func (o coreOutbox) List(ctx context.Context, businessLine string) ([]storage.OutboxEnvelope, error) {
	rows, err := o.o.List(ctx, businessLine)
	if err != nil {
		return nil, mapKernelStorageError(err)
	}
	out := make([]storage.OutboxEnvelope, len(rows))
	for i, e := range rows {
		out[i] = fromKernelEnvelope(e)
	}
	return out, nil
}

func (o coreOutbox) Read(ctx context.Context, businessLine, afterCursor string, kinds []string, limit int) (storage.OutboxPage, error) {
	kk := make([]outbox.Kind, len(kinds))
	for i, k := range kinds {
		kk[i] = outbox.Kind(k)
	}
	if len(kk) == 0 {
		kk = []outbox.Kind{
			outbox.ExecutionCompleted, outbox.ExecutionFailed, outbox.ApprovalRequested,
			outbox.SessionClosed, outbox.SessionDeleted, outbox.InteractionPending,
			outbox.EffectUnknown, outbox.EffectReconciled, outbox.EffectReconciledAfterClose,
			outbox.OutputDelivered, outbox.OutputBlocked,
		}
	}
	if limit <= 0 {
		limit = 100
	}
	page, err := o.o.Read(ctx, outbox.Request{
		BusinessLine: businessLine,
		After:        afterCursor,
		Kinds:        kk,
		Limit:        limit,
	})
	if err != nil {
		return storage.OutboxPage{}, mapKernelStorageError(err)
	}
	out := storage.OutboxPage{
		Events:     make([]storage.OutboxEnvelope, len(page.Events)),
		NextCursor: page.Next,
	}
	for i, e := range page.Events {
		out.Events[i] = fromKernelEnvelope(e)
	}
	return out, nil
}

func (o coreOutbox) RotateEpoch(ctx context.Context) error {
	rot, ok := o.o.(interface{ RotateEpoch(context.Context) error })
	if !ok {
		return storage.ErrUnsupported
	}
	return mapKernelStorageError(rot.RotateEpoch(ctx))
}

func (o coreOutbox) DeleteSession(ctx context.Context, sessionID string) error {
	return mapKernelStorageError(o.o.DeleteSession(ctx, sessionID))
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
	return mapKernelStorageError(err)
}

func (e coreEffects) GetEffect(ctx context.Context, sessionID, effectID string) (storage.EffectRecord, error) {
	got, err := e.effects.Get(ctx, effect.Key{SessionID: sessionID, EffectID: effectID})
	if err != nil {
		return storage.EffectRecord{}, mapKernelStorageError(err)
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
			return mapKernelStorageError(err)
		}
		if got.AdapterID == effect.OutputAdapterID {
			_, err = e.effects.CompleteOutput(ctx, got, effect.VerifiedApproval{}, "receipt-"+effectID)
			return mapKernelStorageError(err)
		}
		_, err = e.effects.MarkDispatchStarted(ctx, key, effect.Dispatch{ReconcileAt: got.ReconcileUntil})
		return mapKernelStorageError(err)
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
	return mapKernelStorageError(err)
}

func (e coreEffects) GetProposal(ctx context.Context, sessionID, proposalID string) (storage.ProposalRecord, error) {
	got, err := e.proposals.GetProposalReceipt(ctx, sessionID, proposalID)
	if err != nil {
		return storage.ProposalRecord{}, mapKernelStorageError(err)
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
		return mapKernelStorageError(err)
	}
	return mapKernelStorageError(e.proposals.DeleteSession(ctx, sessionID))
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
	err := execTx(ctx, toKernelScope(scope), func(txCtx context.Context, exec service.ExecutionStores) error {
		return fn(txCtx, storage.TxStores{
			Log:       coreEventLog{log: exec.Store.Log},
			Waking:    coreWakingLog{waking: exec.Store.Waking},
			Effects:   coreEffects{effects: exec.Effects, proposals: exec.Proposals},
			Deletions: coreDeletions{d: exec.Store.Deletions, clk: m.clk},
		})
	})
	return mapKernelStorageError(err)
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
