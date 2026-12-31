package wiring

import (
	"context"
	"errors"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func TestBuildRejectsIncompleteServiceBeforeAdapters(t *testing.T) {
	for name, damage := range map[string]func(*Stores, *Options){
		"waking":                     func(s *Stores, _ *Options) { s.Waking = nil },
		"transaction":                func(s *Stores, _ *Options) { s.SessionTx = nil },
		"receipts":                   func(s *Stores, _ *Options) { s.ProposalReceipts = nil },
		"ledger":                     func(s *Stores, _ *Options) { s.Effects = nil },
		"deletions":                  func(s *Stores, _ *Options) { s.Deletions = nil },
		"user admission without key": func(_ *Stores, o *Options) { o.Admission.MaxActivePerUser = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			stores := Memory(clock.Real{})
			opts := Options{EffectAdapterFactories: map[string]EffectAdapterFactory{
				"test": func(AdapterServices) effect.AdapterClient {
					t.Fatal("factory observed invalid service")
					return nil
				},
			}}
			damage(&stores, &opts)
			if k, err := Build(stores, opts); k != nil || !errors.Is(err, service.ErrExecutionConfiguration) {
				t.Fatalf("Build returned kernel=%t, err=%v", k != nil, err)
			}
		})
	}
}

type incompleteTransaction struct{ storage.SessionTxManager }

func (m incompleteTransaction) RunSessionTx(ctx context.Context, scope storage.Scope, fn func(context.Context, storage.TxStores) error) error {
	return m.SessionTxManager.RunSessionTx(ctx, scope, func(ctx context.Context, tx storage.TxStores) error {
		tx.Waking = nil
		return fn(ctx, tx)
	})
}

func TestExecutionTxRejectsMissingBoundWaking(t *testing.T) {
	stores := Memory(clock.Real{})
	stores.SessionTx = incompleteTransaction{stores.SessionTx}
	tx := stores.BuildExecutionTx(&session.Store{Clock: clock.Real{}, Waking: stores.Waking})
	err := tx(t.Context(), storage.Scope{SessionID: "ses_v1_000_000_test"}, func(context.Context, service.ExecutionStores) error {
		t.Fatal("transaction used an unbound wake queue")
		return nil
	})
	if !errors.Is(err, storage.ErrInvalid) {
		t.Fatalf("incomplete transaction: %v", err)
	}
}
