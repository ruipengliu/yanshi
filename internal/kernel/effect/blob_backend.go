package effect

import (
	"context"
	"encoding/json"
	"time"

	"github.com/ruipengliu/yanshi/spi/storage"
)

// NewBlobBackend adapts an external spi/storage.EffectLedgerStore into the
// kernel's effect.Backend contract.
func NewBlobBackend(ledger storage.EffectLedgerStore) Backend {
	return blobBackend{ledger: ledger}
}

// NewBlobProposals adapts an external spi/storage.EffectStore (and optional
// EffectLedgerStore for HasSession checks) into effect.ProposalReceipts.
func NewBlobProposals(core storage.EffectStore, ledger storage.EffectLedgerStore) ProposalReceipts {
	return blobProposals{core: core, ledger: ledger}
}

type blobBackend struct {
	ledger storage.EffectLedgerStore
}

func encodeEffectBlob(e Effect, receipts map[string][]byte) (storage.EffectBlob, error) {
	raw, err := json.Marshal(e)
	if err != nil {
		return storage.EffectBlob{}, err
	}
	var nextReconcile time.Time
	if e.DispatchStage == DispatchStarted {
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

func decodeEffectBlob(b storage.EffectBlob) (Effect, error) {
	var e Effect
	if err := json.Unmarshal(b.StateJSON, &e); err != nil {
		return Effect{}, err
	}
	return e, nil
}

func (b blobBackend) ReconcileStats(ctx context.Context) (ReconcileStats, error) {
	st, err := b.ledger.ReconcileStats(ctx)
	if err != nil {
		return ReconcileStats{}, err
	}
	return ReconcileStats{Pending: int64(st.Pending), Unknown: int64(st.Unknown)}, nil
}

func (b blobBackend) HasSession(ctx context.Context, sid string) (bool, error) {
	return b.ledger.HasEffectSession(ctx, sid)
}

func (b blobBackend) Insert(ctx context.Context, e Effect) error {
	blob, err := encodeEffectBlob(e, nil)
	if err != nil {
		return err
	}
	return b.ledger.InsertEffectBlob(ctx, blob)
}

func (b blobBackend) Get(ctx context.Context, key Key) (Effect, error) {
	blob, err := b.ledger.GetEffectBlob(ctx, key.SessionID, key.EffectID)
	if err != nil {
		return Effect{}, err
	}
	return decodeEffectBlob(blob)
}

func (b blobBackend) Update(ctx context.Context, key Key, fn func(*Effect, PutReceipt) error) (Effect, error) {
	var out Effect
	_, err := b.ledger.UpdateEffectBlob(ctx, key.SessionID, key.EffectID, func(blob *storage.EffectBlob) error {
		e, err := decodeEffectBlob(*blob)
		if err != nil {
			return err
		}
		var (
			rcptID   string
			rcptData []byte
		)
		err = fn(&e, func(receiptID string, incoming Receipt, _ time.Time) (bool, error) {
			if raw, ok := blob.Receipts[receiptID]; ok {
				var prior Receipt
				if uerr := json.Unmarshal(raw, &prior); uerr != nil {
					return false, uerr
				}
				if prior != incoming {
					return false, ErrConflict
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
		return Effect{}, err
	}
	return out, nil
}

func (b blobBackend) Claim(ctx context.Context, now, until time.Time, limit int) ([]Effect, error) {
	blobs, err := b.ledger.ClaimDueEffects(ctx, now, until, limit)
	if err != nil {
		return nil, err
	}
	out := make([]Effect, 0, len(blobs))
	for _, blob := range blobs {
		updated, uerr := b.Update(ctx, Key{SessionID: blob.SessionID, EffectID: blob.EffectID}, func(e *Effect, _ PutReceipt) error {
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

func (b blobBackend) PeekDue(context.Context, time.Time) (Key, time.Time, error) {
	return Key{}, time.Time{}, ErrNotFound
}

func (b blobBackend) DeleteSession(ctx context.Context, sid string) error {
	return b.ledger.DeleteSession(ctx, sid)
}

type blobProposals struct {
	core   storage.EffectStore
	ledger storage.EffectLedgerStore
}

func (p blobProposals) HasSession(ctx context.Context, sid string) (bool, error) {
	if p.ledger != nil {
		return p.ledger.HasProposalSession(ctx, sid)
	}
	return false, nil
}

func (p blobProposals) GetProposalReceipt(ctx context.Context, sid, pid string) (ProposalReceipt, error) {
	rec, err := p.core.GetProposal(ctx, sid, pid)
	if err != nil {
		return ProposalReceipt{}, err
	}
	return ProposalReceipt{
		SessionID:      rec.SessionID,
		ProposalID:     rec.ProposalID,
		ProposalDigest: rec.ProposalDigest,
		AcceptedSeq:    rec.AcceptedSeq,
		ResultJSON:     json.RawMessage(rec.ResultJSON),
	}, nil
}

func (p blobProposals) PutProposalReceipt(ctx context.Context, r ProposalReceipt) (ProposalReceipt, error) {
	err := p.core.RecordProposal(ctx, storage.ProposalRecord{
		SessionID:      r.SessionID,
		ProposalID:     r.ProposalID,
		ProposalDigest: r.ProposalDigest,
		AcceptedSeq:    r.AcceptedSeq,
		ResultJSON:     []byte(r.ResultJSON),
	})
	if err != nil {
		return ProposalReceipt{}, err
	}
	return r, nil
}

func (p blobProposals) DeleteSession(ctx context.Context, sid string) error {
	return p.core.DeleteSession(ctx, sid)
}
