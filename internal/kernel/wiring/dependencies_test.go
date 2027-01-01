package wiring

import (
	"errors"
	"testing"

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
}
