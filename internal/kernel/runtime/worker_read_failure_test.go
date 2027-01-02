package runtime

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// 只在接管回查时注错，Load 和每次重试前的 Sync 照常成功。
type takeoverReadLog struct {
	eventlog.Log
	readPage func() ([]*v1.Event, error)
}

func (l *takeoverReadLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	if limit > 0 && limit <= 32 && l.readPage != nil {
		return l.readPage()
	}
	return l.Log.Read(ctx, sid, after, limit)
}

func setupTakeoverRead(t *testing.T) (*drainSetup, *takeoverReadLog) {
	t.Helper()
	d := newDrainSetup(t, 0)
	d.w.cfg.MaxTakeovers = 1
	d.w.cfg.StepErrorBudget = 5 * time.Second
	for range 2 {
		mustStep(t, New(d.w.cfg))
		d.store.Clock.(*clock.Fake).Advance(d.w.cfg.LeaseTTL)
	}
	log := &takeoverReadLog{Log: d.store.Log}
	d.store.Log = log
	return d, log
}

func TestTakeoverReadFailureBudget(t *testing.T) {
	for _, name := range []string{"transient", "persistent"} {
		t.Run(name, func(t *testing.T) {
			d, log := setupTakeoverRead(t)
			w := d.w
			boom := errors.New("storage unavailable")
			log.readPage = func() ([]*v1.Event, error) { return nil, boom }
			if _, err := w.Step(t.Context()); !errors.Is(err, boom) || w.lease == nil {
				t.Fatalf("first read: lease=%v err=%v", w.lease, err)
			}
			if name == "transient" {
				log.readPage = nil
				mustStep(t, w)
				if !w.readDeadline.IsZero() || w.st.Executions.Get("r1").FailureCode != "max_takeovers_exceeded" {
					t.Fatal("successful retry did not finish takeover and clear budget")
				}
				return
			}
			d.store.Clock.(*clock.Fake).Advance(w.cfg.StepErrorBudget)
			if _, err := w.Step(t.Context()); !errors.Is(err, boom) || w.lease != nil || !d.q.Has(d.sid) {
				t.Fatalf("at budget: lease=%v err=%v", w.lease, err)
			}
			if did, err := w.Step(t.Context()); did || err != nil {
				t.Fatalf("parked session immediately reclaimed: did=%v err=%v", did, err)
			}
		})
	}
}

func TestCorruptTakeoverPageParksImmediately(t *testing.T) {
	d, log := setupTakeoverRead(t)
	log.readPage = func() ([]*v1.Event, error) {
		return []*v1.Event{{SessionId: d.sid, Seq: 1}}, nil
	}
	if _, err := d.w.Step(t.Context()); !errors.Is(err, errInvalidTakeoverLog) || d.w.lease != nil || !d.q.Has(d.sid) {
		t.Fatalf("corrupt log: lease=%v err=%v", d.w.lease, err)
	}
	if did, err := d.w.Step(t.Context()); did || err != nil {
		t.Fatalf("immediate retry: did=%t err=%v", did, err)
	}
}

func TestCanceledReadKeepsLeaseForStop(t *testing.T) {
	for _, phase := range []string{"load", "sync", "takeover"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var d *drainSetup
			if phase == "takeover" {
				var log *takeoverReadLog
				d, log = setupTakeoverRead(t)
				log.readPage = func() ([]*v1.Event, error) {
					cancel()
					return nil, ctx.Err()
				}
			} else {
				d = newDrainSetup(t, 0)
				d.w.cfg.StepErrorBudget = 5 * time.Second
				if phase == "sync" {
					mustStep(t, d.w)
				}
				log := &failingReadLog{Log: d.store.Log, sid: d.sid, err: errors.New("read failed")}
				d.store.Log = log
				if _, err := d.w.Step(ctx); !errors.Is(err, log.err) {
					t.Fatal(err)
				}
				// 已达预算的重试恰好遇到停机取消。
				d.store.Clock.(*clock.Fake).Advance(d.w.cfg.StepErrorBudget)
				log.err = context.Canceled
				cancel()
			}
			if _, err := d.w.Step(ctx); !errors.Is(err, context.Canceled) || d.w.lease == nil {
				t.Fatalf("canceled %s: lease=%v err=%v", phase, d.w.lease, err)
			}
			if log, ok := d.store.Log.(*failingReadLog); ok {
				d.store.Log = log.Log
			}
			if err := d.w.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			d.assertReclaimable(t)
		})
	}
}

func TestParkAfterLogDeletion(t *testing.T) {
	ctx := t.Context()
	d := newDrainSetup(t, 0)
	mustStep(t, d.w)
	if err := d.store.Log.Delete(ctx, d.sid); err != nil {
		t.Fatal(err)
	}
	if err := d.w.park(ctx, d.w.now().Add(time.Minute)); err != nil || d.w.lease != nil || d.q.Has(d.sid) {
		t.Fatalf("deleted session: err=%v lease=%v queued=%t", err, d.w.lease, d.q.Has(d.sid))
	}
}

func TestParkRecordsSuspendedAttempt(t *testing.T) {
	d := newDrainSetup(t, 0)
	tracer, recorder := tracing.NewRecorder()
	d.w.cfg.Tracer = tracer
	mustStep(t, d.w)
	if err := d.w.park(t.Context(), d.w.now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	var outcomes []string
	for _, rec := range recorder.Records() {
		var name, outcome string
		rec.Attrs(func(a slog.Attr) bool {
			switch a.Key {
			case tracing.FieldName:
				name = a.Value.String()
			case tracing.FieldOutcome:
				outcome = a.Value.String()
			}
			return true
		})
		if name == "exec.attempt" {
			outcomes = append(outcomes, outcome)
		}
	}
	if len(outcomes) != 1 || outcomes[0] != "suspended" {
		t.Fatalf("attempt outcomes = %v", outcomes)
	}
}
