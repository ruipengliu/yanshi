package service_test

import (
	"errors"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestServiceCoreDependenciesAndCapabilities(t *testing.T) {
	for name, svc := range map[string]*service.Service{
		"nil":           nil,
		"empty":         {},
		"no log":        {Store: &session.Store{}},
		"no session tx": {Store: &session.Store{Log: memstore.New(memstore.Options{}).CoreStores().Log}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := svc.ValidateCoreDependencies(); !errors.Is(err, service.ErrExecutionConfiguration) {
				t.Fatalf("ValidateCoreDependencies = %v", err)
			}
			if svc.Capabilities().CoreSessionLog {
				t.Fatal("incomplete log reported as available")
			}
		})
	}
	k := wiring.New(wiring.Memory(clock.Real{}), wiring.Options{Clock: clock.Real{}})
	if err := k.Service.ValidateCoreDependencies(); err != nil {
		t.Fatalf("ValidateCoreDependencies on full kernel: %v", err)
	}
	caps := k.Service.Capabilities()
	if !caps.CoreSessionLog || !caps.InputDedupIndex || !caps.Interactions || !caps.Effects || !caps.DeletionLifecycle {
		t.Fatalf("unexpected core capabilities on full kernel: %+v", caps)
	}
	if err := k.Service.ValidateRuntimeDependencies(); err != nil {
		t.Fatal(err)
	}
	k.Service.SessionTx = nil
	k.Store.SessionTx = nil
	if k.Service.Capabilities().Effects || !errors.Is(k.Service.ValidateRuntimeDependencies(), service.ErrExecutionConfiguration) {
		t.Fatal("missing transaction still permits effect writes")
	}
}
