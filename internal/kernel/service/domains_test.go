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

func TestServiceDeepModulesAndFailClosedConstructors(t *testing.T) {
	var nilSvc *service.Service
	if err := nilSvc.ValidateCoreDependencies(); !errors.Is(err, service.ErrExecutionConfiguration) {
		t.Fatalf("expected ErrExecutionConfiguration for nil service, got %v", err)
	}
	if _, err := nilSvc.Engine(); !errors.Is(err, service.ErrExecutionConfiguration) {
		t.Fatalf("expected Engine() fail-closed on nil service, got %v", err)
	}

	empty := &service.Service{}
	if _, err := empty.EffectGovernor(); !errors.Is(err, service.ErrExecutionConfiguration) {
		t.Fatalf("expected EffectGovernor() fail-closed on empty service, got %v", err)
	}
	if _, err := empty.Lifecycle(); !errors.Is(err, service.ErrExecutionConfiguration) {
		t.Fatalf("expected Lifecycle() fail-closed on empty service, got %v", err)
	}

	// Store with Log but missing Waking must still fail closed.
	logOnly := &service.Service{
		Store: &session.Store{Log: memlog.New()},
	}
	if _, err := logOnly.Engine(); !errors.Is(err, service.ErrExecutionConfiguration) {
		t.Fatalf("expected ErrExecutionConfiguration when Store.Waking is nil, got %v", err)
	}
	if caps := logOnly.Capabilities(); caps.CoreSessionLog {
		t.Fatal("expected CoreSessionLog=false when Store.Waking is nil")
	}

	// Full memory wiring satisfies all three deep module constructors.
	k := wiring.New(wiring.Memory(clock.Real{}), wiring.Options{Clock: clock.Real{}})
	if err := k.Service.ValidateCoreDependencies(); err != nil {
		t.Fatalf("ValidateCoreDependencies on full kernel: %v", err)
	}
	caps := k.Service.Capabilities()
	if !caps.CoreSessionLog || !caps.InputDedupIndex || !caps.Interactions || !caps.Effects || !caps.DeletionLifecycle {
		t.Fatalf("unexpected core capabilities on full kernel: %+v", caps)
	}
	if _, err := k.Service.Engine(); err != nil {
		t.Fatalf("Engine() failed on full kernel: %v", err)
	}
	if _, err := k.Service.EffectGovernor(); err != nil {
		t.Fatalf("EffectGovernor() failed on full kernel: %v", err)
	}
	if _, err := k.Service.Lifecycle(); err != nil {
		t.Fatalf("Lifecycle() failed on full kernel: %v", err)
	}
}
