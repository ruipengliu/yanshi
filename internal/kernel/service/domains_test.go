package service_test

import (
	"errors"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func TestServiceValidateCoreDependenciesAndDomainViews(t *testing.T) {
	var nilSvc *service.Service
	if err := nilSvc.ValidateCoreDependencies(); !errors.Is(err, service.ErrExecutionConfiguration) {
		t.Fatalf("expected ErrExecutionConfiguration for nil service, got %v", err)
	}

	empty := &service.Service{}
	if err := empty.ValidateCoreDependencies(); !errors.Is(err, service.ErrExecutionConfiguration) {
		t.Fatalf("expected ErrExecutionConfiguration for empty service, got %v", err)
	}

	// Store with Log but missing Waking must still fail closed.
	logOnly := &service.Service{
		Store: &session.Store{Log: memlog.New()},
	}
	if err := logOnly.ValidateCoreDependencies(); !errors.Is(err, service.ErrExecutionConfiguration) {
		t.Fatalf("expected ErrExecutionConfiguration when Store.Waking is nil, got %v", err)
	}
	if caps := logOnly.Capabilities(); caps.CoreSessionLog {
		t.Fatal("expected CoreSessionLog=false when Store.Waking is nil")
	}

	// Full memory wiring satisfies core dependencies and populates domain views honestly.
	k := wiring.New(wiring.Memory(clock.Real{}), wiring.Options{Clock: clock.Real{}})
	if err := k.Service.ValidateCoreDependencies(); err != nil {
		t.Fatalf("ValidateCoreDependencies on full kernel: %v", err)
	}
	caps := k.Service.Capabilities()
	if !caps.CoreSessionLog || !caps.InputDedupIndex || !caps.Interactions || !caps.Effects || !caps.DeletionLifecycle {
		t.Fatalf("unexpected core capabilities on full kernel: %+v", caps)
	}
	if k.Service.SessionExec().Store != k.Store {
		t.Fatal("expected SessionExec().Store to match k.Store")
	}
	if k.Service.EffectGovernance().Effects == nil {
		t.Fatal("expected EffectGovernance().Effects to be populated")
	}
	if k.Service.Compliance().Deletions == nil {
		t.Fatal("expected Compliance().Deletions to be populated")
	}
}
