package sim

import (
	"context"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/model"
	"yanshi/internal/usage"
)

func TestSteerConflictChecksQuotaBeforeNewRun(t *testing.T) {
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
	// 在读完初始投影、追加插话之前插入原 Run 的最后计量与中断。
	w.svc.RecentDevice = func(ctx context.Context, bl, eu string) string {
		w.svc.RecentDevice = nil
		scope := usage.Scope{SessionID: sid, BusinessLine: bl, EndUser: eu}
		w.meter.Model(ctx, scope, "last-use", "sim@1", "sim/m", &v1.Usage{InputTokens: 7000}, w.clock.Now())
		if err := w.svc.Interrupt(ctx, sid, first.RunID); err != nil {
			t.Fatal(err)
		}
		return ""
	}
	if err := w.submitInput(sid, model.TextBlocks("second")); err != nil {
		t.Fatal(err)
	}
	requireCoverage(t, w.Stats, "QuotaRejections")
	if len(w.violations) != 0 {
		t.Fatal(w.violations)
	}
	if status, err := w.svc.InputStatus(ctx, sid, "in-1"); err != nil || status.Found {
		t.Fatalf("quota rejection left a receipt: %+v, %v", status, err)
	}
	// 被接受过的输入在超额期间仍能取得原回执。
	if got, err := w.svc.SubmitWithID(ctx, sid, "original", model.TextBlocks("first")); err != nil || !got.Duplicate || got.RunID != first.RunID {
		t.Fatalf("retry while over quota: %+v, %v", got, err)
	}
}
