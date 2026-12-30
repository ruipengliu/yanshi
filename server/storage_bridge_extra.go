package server

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// --- EffectLedgerStore -> effect.Backend bridge ---

type spiEffectLedgerBridge struct {
	ledger storage.EffectLedgerStore
}

func encodeEffectBlob(e effect.Effect, receipts map[string][]byte) (storage.EffectBlob, error) {
	raw, err := json.Marshal(e)
	if err != nil {
		return storage.EffectBlob{}, err
	}
	var nextReconcile time.Time
	if e.DispatchStage == effect.DispatchStarted {
		nextReconcile = e.NextReconcileAt
	}
	return storage.EffectBlob{
		SessionID:           e.SessionID,
		EffectID:            e.EffectID,
		Outcome:             string(e.OutcomeKnowledge),
		NextReconcileAt:     nextReconcile,
		ReconcileLeaseUntil: e.ReconcileLeaseUntil,
		StateJSON:           raw,
		Receipts:            receipts,
	}, nil
}

func decodeEffectBlob(b storage.EffectBlob) (effect.Effect, error) {
	var e effect.Effect
	if err := json.Unmarshal(b.StateJSON, &e); err != nil {
		return effect.Effect{}, err
	}
	return e, nil
}

func (b spiEffectLedgerBridge) ReconcileStats(ctx context.Context) (effect.ReconcileStats, error) {
	st, err := b.ledger.ReconcileStats(ctx)
	if err != nil {
		return effect.ReconcileStats{}, mapSPIStorageErr(err)
	}
	return effect.ReconcileStats{Pending: int64(st.Pending), Unknown: int64(st.Unknown)}, nil
}

func (b spiEffectLedgerBridge) HasSession(ctx context.Context, sid string) (bool, error) {
	ok, err := b.ledger.HasEffectSession(ctx, sid)
	return ok, mapSPIStorageErr(err)
}

func (b spiEffectLedgerBridge) Insert(ctx context.Context, e effect.Effect) error {
	blob, err := encodeEffectBlob(e, nil)
	if err != nil {
		return err
	}
	return mapSPIStorageErr(b.ledger.InsertEffectBlob(ctx, blob))
}

func (b spiEffectLedgerBridge) Get(ctx context.Context, key effect.Key) (effect.Effect, error) {
	blob, err := b.ledger.GetEffectBlob(ctx, key.SessionID, key.EffectID)
	if err != nil {
		return effect.Effect{}, mapSPIStorageErr(err)
	}
	return decodeEffectBlob(blob)
}

func (b spiEffectLedgerBridge) Update(ctx context.Context, key effect.Key, fn func(*effect.Effect, effect.PutReceipt) error) (effect.Effect, error) {
	var out effect.Effect
	_, err := b.ledger.UpdateEffectBlob(ctx, key.SessionID, key.EffectID, func(blob *storage.EffectBlob) error {
		e, err := decodeEffectBlob(*blob)
		if err != nil {
			return err
		}
		var (
			rcptID   string
			rcptData []byte
		)
		err = fn(&e, func(receiptID string, incoming effect.Receipt, _ time.Time) (bool, error) {
			if raw, ok := blob.Receipts[receiptID]; ok {
				var prior effect.Receipt
				if uerr := json.Unmarshal(raw, &prior); uerr != nil {
					return false, uerr
				}
				if prior != incoming {
					return false, effect.ErrConflict
				}
				return false, nil
			}
			enc, merr := json.Marshal(incoming)
			if merr != nil {
				return false, merr
			}
			rcptID, rcptData = receiptID, enc
			return true, nil
		})
		if err != nil {
			return err
		}
		if rcptID != "" {
			if blob.Receipts == nil {
				blob.Receipts = make(map[string][]byte)
			}
			blob.Receipts[rcptID] = rcptData
		}
		nextBlob, err := encodeEffectBlob(e, blob.Receipts)
		if err != nil {
			return err
		}
		*blob = nextBlob
		out = e
		return nil
	})
	if err != nil {
		return effect.Effect{}, mapSPIStorageErr(err)
	}
	return out, nil
}

func (b spiEffectLedgerBridge) Claim(ctx context.Context, now, until time.Time, limit int) ([]effect.Effect, error) {
	blobs, err := b.ledger.ClaimDueEffects(ctx, now, until, limit)
	if err != nil {
		return nil, mapSPIStorageErr(err)
	}
	out := make([]effect.Effect, 0, len(blobs))
	for _, blob := range blobs {
		updated, uerr := b.Update(ctx, effect.Key{SessionID: blob.SessionID, EffectID: blob.EffectID}, func(e *effect.Effect, _ effect.PutReceipt) error {
			e.ReconcileClaim++
			e.ReconcileLeaseUntil = until
			e.UpdatedAt = now
			return nil
		})
		if uerr != nil {
			continue
		}
		out = append(out, updated)
	}
	return out, nil
}

func (b spiEffectLedgerBridge) PeekDue(context.Context, time.Time) (effect.Key, time.Time, error) {
	return effect.Key{}, time.Time{}, effect.ErrNotFound
}

func (b spiEffectLedgerBridge) DeleteSession(ctx context.Context, sid string) error {
	return mapSPIStorageErr(b.ledger.DeleteSession(ctx, sid))
}

// --- EffectStore -> effect.ProposalReceipts bridge ---

type spiProposalBridge struct {
	core   storage.EffectStore
	ledger storage.EffectLedgerStore
}

func (p spiProposalBridge) HasSession(ctx context.Context, sid string) (bool, error) {
	if p.ledger != nil {
		ok, err := p.ledger.HasProposalSession(ctx, sid)
		return ok, mapSPIStorageErr(err)
	}
	return false, nil
}

func (p spiProposalBridge) GetProposalReceipt(ctx context.Context, sid, id string) (effect.ProposalReceipt, error) {
	rec, err := p.core.GetProposal(ctx, sid, id)
	if err != nil {
		return effect.ProposalReceipt{}, mapSPIStorageErr(err)
	}
	return effect.ProposalReceipt{
		SessionID:      rec.SessionID,
		ProposalID:     rec.ProposalID,
		ProposalDigest: rec.ProposalDigest,
		AcceptedSeq:    rec.AcceptedSeq,
		ResultJSON:     json.RawMessage(rec.ResultJSON),
	}, nil
}

func (p spiProposalBridge) PutProposalReceipt(ctx context.Context, r effect.ProposalReceipt) (effect.ProposalReceipt, error) {
	err := p.core.RecordProposal(ctx, storage.ProposalRecord{
		SessionID:      r.SessionID,
		ProposalID:     r.ProposalID,
		ProposalDigest: r.ProposalDigest,
		AcceptedSeq:    r.AcceptedSeq,
		ResultJSON:     []byte(r.ResultJSON),
	})
	if err != nil {
		return effect.ProposalReceipt{}, mapSPIStorageErr(err)
	}
	return p.GetProposalReceipt(ctx, r.SessionID, r.ProposalID)
}

func (p spiProposalBridge) DeleteSession(ctx context.Context, sid string) error {
	return mapSPIStorageErr(p.core.DeleteSession(ctx, sid))
}

// --- SessionIndex -> lifecycle.Index bridge ---

type spiSessionIndexBridge struct{ core storage.SessionIndex }

func fromSPISession(s storage.SessionRecord) *lifecycle.Session {
	return &lifecycle.Session{
		ID:             s.ID,
		BusinessLine:   s.BusinessLine,
		EndUser:        s.EndUser,
		TargetID:       s.TargetID,
		CreatedAt:      s.CreatedAt,
		LastInputAt:    s.LastInputAt,
		ClosedAt:       s.ClosedAt,
		DeleteAt:       s.DeleteAt,
		NextDue:        s.NextDue,
		HiddenFromList: s.HiddenFromList,
	}
}

func toSPISession(s *lifecycle.Session) storage.SessionRecord {
	if s == nil {
		return storage.SessionRecord{}
	}
	return storage.SessionRecord{
		ID:             s.ID,
		BusinessLine:   s.BusinessLine,
		EndUser:        s.EndUser,
		TargetID:       s.TargetID,
		CreatedAt:      s.CreatedAt,
		LastInputAt:    s.LastInputAt,
		ClosedAt:       s.ClosedAt,
		DeleteAt:       s.DeleteAt,
		NextDue:        s.NextDue,
		HiddenFromList: s.HiddenFromList,
	}
}

func toSPIAgentFilter(f lifecycle.AgentFilter) storage.AgentFilter {
	return storage.AgentFilter{Only: f.Only, Except: slices.Clone(f.Except)}
}

func fromSPISessionPage(rows []storage.SessionRecord, next string, err error) ([]*lifecycle.Session, string, error) {
	if err != nil {
		return nil, "", mapSPIStorageErr(err)
	}
	out := make([]*lifecycle.Session, len(rows))
	for i, r := range rows {
		out[i] = fromSPISession(r)
	}
	return out, next, nil
}

func (idx spiSessionIndexBridge) Put(ctx context.Context, s *lifecycle.Session) (bool, error) {
	ok, err := idx.core.Put(ctx, toSPISession(s))
	return ok, mapSPIStorageErr(err)
}

func (idx spiSessionIndexBridge) Touch(ctx context.Context, endUser, id string, at time.Time) error {
	return mapSPIStorageErr(idx.core.Touch(ctx, endUser, id, at))
}

func (idx spiSessionIndexBridge) SetNextDue(ctx context.Context, endUser, id string, at time.Time) error {
	return mapSPIStorageErr(idx.core.SetNextDue(ctx, endUser, id, at))
}

func (idx spiSessionIndexBridge) ScheduledAfter(ctx context.Context, bl, afterID string, limit int) ([]string, error) {
	ids, err := idx.core.ScheduledAfter(ctx, bl, afterID, limit)
	return ids, mapSPIStorageErr(err)
}

func (idx spiSessionIndexBridge) MarkClosed(ctx context.Context, endUser, id string, at time.Time) error {
	return mapSPIStorageErr(idx.core.MarkClosed(ctx, endUser, id, at))
}

func (idx spiSessionIndexBridge) Get(ctx context.Context, endUser, id string) (*lifecycle.Session, error) {
	s, err := idx.core.Get(ctx, endUser, id)
	if err != nil {
		return nil, mapSPIStorageErr(err)
	}
	return fromSPISession(s), nil
}

func (idx spiSessionIndexBridge) LookupSession(ctx context.Context, id string) (*lifecycle.Session, error) {
	s, err := idx.core.LookupSession(ctx, id)
	if err != nil {
		return nil, mapSPIStorageErr(err)
	}
	return fromSPISession(s), nil
}

func (idx spiSessionIndexBridge) List(ctx context.Context, bl, eu, cursor string, limit int) ([]*lifecycle.Session, string, error) {
	return fromSPISessionPage(idx.core.List(ctx, bl, eu, cursor, limit))
}

func (idx spiSessionIndexBridge) ListStable(ctx context.Context, bl, eu, cursor string, limit int) ([]*lifecycle.Session, string, error) {
	return fromSPISessionPage(idx.core.ListStable(ctx, bl, eu, cursor, limit))
}

func (idx spiSessionIndexBridge) ListStableVisible(ctx context.Context, bl, eu, cursor string, limit int) ([]*lifecycle.Session, string, error) {
	return fromSPISessionPage(idx.core.ListStableVisible(ctx, bl, eu, cursor, limit))
}

func (idx spiSessionIndexBridge) IDsOf(ctx context.Context, bl, eu string) ([]string, error) {
	ids, err := idx.core.IDsOf(ctx, bl, eu)
	return ids, mapSPIStorageErr(err)
}

func (idx spiSessionIndexBridge) IdleBefore(ctx context.Context, bl string, f lifecycle.AgentFilter, t time.Time, limit int) ([]string, error) {
	ids, err := idx.core.IdleBefore(ctx, bl, toSPIAgentFilter(f), t, limit)
	return ids, mapSPIStorageErr(err)
}

func (idx spiSessionIndexBridge) ClosedBefore(ctx context.Context, bl string, f lifecycle.AgentFilter, t time.Time, limit int) ([]string, error) {
	ids, err := idx.core.ClosedBefore(ctx, bl, toSPIAgentFilter(f), t, limit)
	return ids, mapSPIStorageErr(err)
}

func (idx spiSessionIndexBridge) DueBefore(ctx context.Context, bl string, t time.Time, limit int) ([]string, error) {
	ids, err := idx.core.DueBefore(ctx, bl, t, limit)
	return ids, mapSPIStorageErr(err)
}

func (idx spiSessionIndexBridge) Delete(ctx context.Context, endUser, id string) error {
	return mapSPIStorageErr(idx.core.Delete(ctx, endUser, id))
}

// --- ArtifactMetaStore -> artifact.MetaStore bridge ---

type spiArtifactMetaBridge struct{ core storage.ArtifactMetaStore }

func fromSPIArtifactMeta(m storage.ArtifactMeta) *artifact.Meta {
	return &artifact.Meta{
		ID:         m.ID,
		SessionID:  m.SessionID,
		Name:       m.Name,
		MimeType:   m.MimeType,
		Size:       m.Size,
		SHA256:     m.SHA256,
		CreatedAt:  m.CreatedAt,
		BlockedAt:  m.BlockedAt,
		PurgeState: m.PurgeState,
	}
}

func (a spiArtifactMetaBridge) Create(ctx context.Context, m *artifact.Meta) error {
	return mapSPIStorageErr(a.core.Create(ctx, storage.ArtifactMeta{
		ID:         m.ID,
		SessionID:  m.SessionID,
		Name:       m.Name,
		MimeType:   m.MimeType,
		Size:       m.Size,
		SHA256:     m.SHA256,
		CreatedAt:  m.CreatedAt,
		BlockedAt:  m.BlockedAt,
		PurgeState: m.PurgeState,
	}))
}

func (a spiArtifactMetaBridge) Get(ctx context.Context, sessionID, id string) (*artifact.Meta, error) {
	m, err := a.core.Get(ctx, sessionID, id)
	if err != nil {
		return nil, mapSPIStorageErr(err)
	}
	return fromSPIArtifactMeta(m), nil
}

func (a spiArtifactMetaBridge) Lookup(ctx context.Context, id string) (*artifact.Meta, error) {
	m, err := a.core.Lookup(ctx, id)
	if err != nil {
		return nil, mapSPIStorageErr(err)
	}
	return fromSPIArtifactMeta(m), nil
}

func (a spiArtifactMetaBridge) List(ctx context.Context, sessionID string) ([]*artifact.Meta, error) {
	rows, err := a.core.List(ctx, sessionID)
	if err != nil {
		return nil, mapSPIStorageErr(err)
	}
	out := make([]*artifact.Meta, len(rows))
	for i, r := range rows {
		out[i] = fromSPIArtifactMeta(r)
	}
	return out, nil
}

func (a spiArtifactMetaBridge) BlockSession(ctx context.Context, sessionID string, at time.Time) error {
	return mapSPIStorageErr(a.core.BlockSession(ctx, sessionID, at))
}

func (a spiArtifactMetaBridge) Delete(ctx context.Context, sessionID, id string) error {
	return mapSPIStorageErr(a.core.Delete(ctx, sessionID, id))
}

// --- SnapshotStore -> session.Snapshots bridge ---

type spiSnapshotBridge struct{ core storage.SnapshotStore }

func (s spiSnapshotBridge) Get(ctx context.Context, sessionID string) (*v2.SessionSnapshot, error) {
	snap, err := s.core.Get(ctx, sessionID)
	return snap, mapSPIStorageErr(err)
}

func (s spiSnapshotBridge) Put(ctx context.Context, snap *v2.SessionSnapshot) error {
	return mapSPIStorageErr(s.core.Put(ctx, snap))
}

func (s spiSnapshotBridge) Delete(ctx context.Context, sessionID string) error {
	return mapSPIStorageErr(s.core.Delete(ctx, sessionID))
}

// --- InputIndexStore -> inputindex.Store bridge ---

type spiInputIndexBridge struct{ core storage.InputIndexStore }

func (i spiInputIndexBridge) IndexAppend(ctx context.Context, sid string, expectedSeq uint64, events []*v2.Event) error {
	return mapSPIStorageErr(i.core.IndexAppend(ctx, sid, expectedSeq, events))
}

func (i spiInputIndexBridge) Lookup(ctx context.Context, sid, inputID string, throughSeq uint64) ([]inputindex.Acceptance, error) {
	rows, err := i.core.Lookup(ctx, sid, inputID, throughSeq)
	if err != nil {
		return nil, mapSPIStorageErr(err)
	}
	out := make([]inputindex.Acceptance, len(rows))
	for k, r := range rows {
		out[k] = inputindex.Acceptance{
			SessionID:      r.SessionID,
			InputID:        r.InputID,
			EventID:        r.EventID,
			ExecID:         r.ExecID,
			Kind:           r.Kind,
			AnsweredCallID: r.AnsweredCallID,
			AcceptedSeq:    r.AcceptedSeq,
			CausalRootSeq:  r.CausalRootSeq,
			CreatedAt:      r.CreatedAt,
		}
	}
	return out, nil
}

func (i spiInputIndexBridge) State(ctx context.Context, sid string) (inputindex.IndexState, error) {
	st, err := i.core.State(ctx, sid)
	return inputindex.IndexState{
		IndexedThroughSeq: st.IndexedThroughSeq,
		CurrentExecID:     st.CurrentExecID,
		CurrentExecSeq:    st.CurrentExecSeq,
		UpdatedAt:         st.UpdatedAt,
	}, mapSPIStorageErr(err)
}

func (i spiInputIndexBridge) BackfillPage(ctx context.Context, sid string, after uint64, events []*v2.Event) error {
	return mapSPIStorageErr(i.core.BackfillPage(ctx, sid, after, events))
}

func (i spiInputIndexBridge) DeleteSession(ctx context.Context, sid string) error {
	return mapSPIStorageErr(i.core.DeleteSession(ctx, sid))
}

func (i spiInputIndexBridge) HasSession(ctx context.Context, sid string) (bool, error) {
	ok, err := i.core.HasSession(ctx, sid)
	return ok, mapSPIStorageErr(err)
}

// --- InteractionIndexStore -> interaction.Store bridge ---

type spiInteractionIndexBridge struct{ core storage.InteractionIndexStore }

func (i spiInteractionIndexBridge) Lookup(ctx context.Context, sid, id string, through uint64) (interaction.Row, error) {
	row, err := i.core.Lookup(ctx, sid, id, through)
	return interaction.Row{
		ID:             row.ID,
		ExecID:         row.ExecID,
		Kind:           row.Kind,
		SourceExecID:   row.SourceExecID,
		Version:        row.Version,
		ResponderScope: slices.Clone(row.ResponderScope),
		Deadline:       row.Deadline,
		OpenedSeq:      row.OpenedSeq,
		RespondedSeq:   row.RespondedSeq,
		InvalidatedSeq: row.InvalidatedSeq,
		ResponseID:     row.ResponseID,
		ResponseDigest: row.ResponseDigest,
	}, mapSPIStorageErr(err)
}

func (i spiInteractionIndexBridge) Watermark(ctx context.Context, sid string) (uint64, error) {
	w, err := i.core.Watermark(ctx, sid)
	return w, mapSPIStorageErr(err)
}

func (i spiInteractionIndexBridge) IndexAppend(ctx context.Context, sid string, after uint64, events []*v2.Event) error {
	return mapSPIStorageErr(i.core.IndexAppend(ctx, sid, after, events))
}

func (i spiInteractionIndexBridge) BackfillPage(ctx context.Context, sid string, after uint64, events []*v2.Event) error {
	return mapSPIStorageErr(i.core.BackfillPage(ctx, sid, after, events))
}

func (i spiInteractionIndexBridge) DeleteSession(ctx context.Context, sid string) error {
	return mapSPIStorageErr(i.core.DeleteSession(ctx, sid))
}

func (i spiInteractionIndexBridge) HasSession(ctx context.Context, sid string) (bool, error) {
	ok, err := i.core.HasSession(ctx, sid)
	return ok, mapSPIStorageErr(err)
}
