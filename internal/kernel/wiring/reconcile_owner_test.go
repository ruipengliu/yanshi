package wiring

import (
	"context"
	"errors"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

type pollRecorder struct {
	bareRecorder
	polls int
}

func (r *pollRecorder) Reconcile(context.Context, effect.Effect) (*effect.Evidence, error) {
	r.polls++
	return nil, nil
}

// 仅支持查询的效果也会把账本行交给扩展，不能在注销后绕过可见性检查。
func TestReconcileObservesAccountVisibility(t *testing.T) {
	for _, mode := range []string{"live", "erased", "denied"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			r := registration()
			r.ApprovalMode = ApprovalModeExempt
			r.Spec.ReconcileMode = v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
			c := &pollRecorder{}
			k, st, in := adapterKernel(t, Options{AdapterCatalog: mustCatalog(t, r), EffectAdapters: map[string]effect.AdapterClient{r.AdapterID: c}})
			row, err := submitAdapter(ctx, k, st, in)
			adapterMust(t, err)
			st, err = k.Service.Load(ctx, st.SessionID)
			adapterMust(t, err)
			handled, err := k.DispatchPendingEffect(ctx, st, row.ExecID)
			adapterMust(t, err)
			if !handled || c.calls != 1 {
				t.Fatal("initial dispatch missing")
			}
			clk := k.Store.Clock.(*clock.Fake)
			clk.Advance(10 * time.Second)
			rc := k.Reconciler(nil)
			switch mode {
			case "erased":
				_, err = k.Service.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: "user", RequestID: "remove", RequestedAt: clk.Now()})
				adapterMust(t, err)
			case "denied":
				ctx = service.WithAccess(ctx, func(string, string) bool { return false })
			}
			status, checkErr := rc.SessionStatus(ctx, row)
			err = rc.Step(ctx, 1)
			if mode == "live" {
				if err != nil || checkErr != nil || c.polls != 1 || c.calls != 1 || !status.Open || status.ExecID != row.ExecID {
					t.Fatalf("live status=%v polls=%d err=%v checkErr=%v", status.Open, c.polls, err, checkErr)
				}
				return
			}
			if mode == "erased" && (!errors.Is(checkErr, effect.ErrDeleted) || err != nil) {
				t.Errorf("deleted effect: status=%v step=%v", checkErr, err)
			}
			if mode == "denied" && !errors.Is(checkErr, service.ErrNotFound) {
				t.Errorf("visibility error=%v", checkErr)
			}
			if checkErr == nil || status.Open || status.ExecID != "" || c.polls != 0 || c.calls != 1 {
				t.Fatalf("disclosed after %s: open=%v polls=%d calls=%d err=%v", mode, status.Open, c.polls, c.calls, err)
			}
		})
	}
}
