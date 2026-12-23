package sim

import (
	"context"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

func TestSteerConflictChecksQuotaBeforeNewExecution(t *testing.T) {
	w, err := New(Options{Seed: 24, Workers: 1, Sessions: 1})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	sid := w.sessions[0]
	first, err := w.svc.SubmitWithID(ctx, sid, "original", model.TextBlocks("first"))
	if err != nil {
		t.Fatal(err)
	}
	w.svc.RecentDevice = func(ctx context.Context, bl, eu string) string {
		w.svc.RecentDevice = nil
		scope := usage.Scope{SessionID: sid, BusinessLine: bl, EndUser: eu}
		w.meter.Model(ctx, scope, "last-use", "sim@1", "echo/any", &v2.Usage{InputTokens: 7000}, w.clock.Now())
		if err := w.svc.Interrupt(ctx, sid, first.ExecID); err != nil {
			t.Fatal(err)
		}
		return ""
	}
	if err := w.submitInput(ctx, 0, sid); err != nil {
		t.Fatal(err)
	}
	requireCoverage(t, w.Stats, "QuotaRejections")
	if len(w.violations) != 0 {
		t.Fatal(w.violations)
	}
	if status, err := w.svc.InputStatus(ctx, sid, "in-1"); err != nil || status.Found {
		t.Fatalf("quota rejection left a receipt: %+v, %v", status, err)
	}
	if got, err := w.svc.SubmitWithID(ctx, sid, "original", model.TextBlocks("first")); err != nil || !got.Duplicate || got.ExecID != first.ExecID {
		t.Fatalf("retry while over quota: %+v, %v", got, err)
	}
}
