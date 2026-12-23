package runtime

import (
	"context"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/usage"
)

func (w *Worker) usageScope() usage.Scope {
	return usage.Scope{
		SessionID:    w.st.SessionID,
		BusinessLine: w.st.Created.GetBusinessLine(),
		EndUser:      w.st.Created.GetEndUser(),
	}
}

func (w *Worker) overQuota(ctx context.Context, where string) (*usage.Period, error) {
	return w.cfg.ModelGateway.CheckQuota(ctx, w.usageScope(), where)
}

func (w *Worker) quotaPark(p *usage.Period) time.Time {
	if t := w.now().Add(w.cfg.QuotaRecheck); t.Before(p.ResetAt) {
		return t
	}
	return p.ResetAt
}

func (w *Worker) suspendOverQuota(ctx context.Context) (bool, error) {
	p, err := w.overQuota(ctx, "execution")
	if err != nil || p == nil {
		return false, err
	}
	return true, w.park(ctx, w.quotaPark(p))
}
