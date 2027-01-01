package wiring

import (
	"context"
	"errors"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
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

func TestSessionTxRejectsMissingWakingAndInvalidWake(t *testing.T) {
	scope := storage.Scope{SessionID: "ses_v1_000_000_test"}
	if err := storage.ValidateSessionCommit(scope, storage.SessionCommit{Wake: &storage.Wake{}}); !errors.Is(err, storage.ErrInvalid) {
		t.Fatalf("wake without events: %v", err)
	}
	stores := Memory(clock.Real{})
	effs, props, memTx := effect.NewMemWithTx(clock.Real{}, stores.Deletions)
	tx := effect.NewMemSessionTx(memTx, effect.MemSessionTxConfig{
		Log:       stores.Log,
		Effects:   effs.Backend(),
		Proposals: props.Backend(),
		Deletions: stores.Deletions,
	})
	_, err := tx.Transact(t.Context(), scope, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{
			Wake:   &storage.Wake{},
			Events: []*v1.Event{{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u"}}}},
		}, nil
	})
	if !errors.Is(err, storage.ErrInvalid) {
		t.Fatalf("missing waking log: %v", err)
	}
}
