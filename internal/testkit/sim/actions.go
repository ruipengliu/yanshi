package sim

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

// Run 推进故障注入阶段，随后收敛并验证所有纯 L0 不变量。
func (w *World) Run() error {
	ctx := context.Background()
	for range w.opts.Ticks {
		if err := w.tick(ctx); err != nil {
			var sf *storeFault
			if errors.As(err, &sf) {
				w.tracef("uncertain write: %v", err)
			} else {
				return err
			}
		}
		if w.poolViolation != nil {
			return w.poolViolation
		}
		if len(w.violations) > 0 {
			return errors.New(w.violations[0])
		}
	}
	if w.opts.KeyedCreates && w.faults {
		if err := w.exerciseKeyedCreates(); err != nil {
			return err
		}
	}
	if err := w.quiesce(); err != nil {
		return err
	}
	if w.opts.KeyedCreates && w.faults {
		if err := w.checkDeletedKeyedCreates(); err != nil {
			return err
		}
	}
	if err := w.CheckInvariants(); err != nil {
		return err
	}
	if w.poolViolation != nil {
		return w.poolViolation
	}
	if len(w.violations) > 0 {
		return errors.New(w.violations[0])
	}
	return nil
}

func (w *World) tick(ctx context.Context) error {
	x := w.rng.Float64()
	switch {
	case x < 0.42:
		return w.stepWorker(w.rng.IntN(len(w.workers)))
	case x < 0.56:
		return w.act(ctx)
	case x < 0.64:
		w.clock.Advance(time.Duration(1+w.rng.IntN(8)) * time.Second)
	case x < 0.70:
		if _, err := w.stepJanitorDid(0); err != nil {
			return err
		}
	case x < 0.74:
		return w.stepControllers()
	case x < 0.78:
		if w.opts.Effects {
			return w.stepEffects(false)
		}
		return w.act(ctx)
	case x < 0.84:
		if _, err := w.consumeOutbox(ctx, w.faults); err != nil {
			return err
		}
	case x < 0.90:
		return w.maintainDuesAndSchedules(ctx)
	case x < 0.94:
		return w.exerciseLifecycleAction(ctx)
	default:
		if w.opts.Tiers {
			return w.maybeSetTier(ctx)
		}
		if w.opts.Redo && w.chance(0.35) {
			return w.maybeRedo(ctx)
		}
		return w.act(ctx)
	}
	return nil
}

func (w *World) stepWorker(i int) error {
	ctx, cancel := context.WithCancel(context.Background())
	if w.opts.MaintainDues {
		if err := w.promoteQueues(ctx); err != nil {
			cancel()
			return err
		}
	}
	crashed := false
	w.crash = func() { crashed = true; cancel() }
	defer func() { w.crash = nil; cancel() }()
	wk := w.workers[i]
	if w.faults && w.chance(0.03) {
		w.Stats.GracefulStops++
		if err := wk.Stop(ctx); err != nil {
			w.tracef("stop %s: %v", wk.ID(), err)
		}
		w.workers[i] = w.newWorker(i)
		w.Stats.Handoffs++
		return nil
	}
	did, err := wk.Step(ctx)
	if crashed {
		w.Stats.Crashes++
		w.workers[i] = w.newWorker(i)
		w.tracef("crash %s", wk.ID())
		return nil
	}
	if err != nil {
		w.tracef("worker %s: %v", wk.ID(), err)
		var sf *storeFault
		if w.faults && (errors.As(err, &sf) || errors.Is(err, errDirectoryDown) || errors.Is(err, context.Canceled) || errors.Is(err, workqueue.ErrLeaseLost)) {
			w.Stats.Retried++
			return nil
		}
		if w.faults && (errors.Is(err, eventlog.ErrConflict) || errors.Is(err, session.ErrGone)) {
			return nil
		}
		w.Stats.Retried++
		return nil
	}
	if did {
		w.tracef("step %s", wk.ID())
	}
	return nil
}

func (w *World) stepControllers() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := w.controllers[0]
	if w.faults && w.chance(0.05) {
		w.Stats.ControllerCrashes++
		w.controllers[0] = w.newController()
		return nil
	}
	if _, err := c.Step(ctx); err != nil {
		return fmt.Errorf("controller step: %w", err)
	}
	if w.chance(0.2) {
		if err := c.Reap(ctx); err != nil && !errors.Is(err, sandbox.ErrStopConflict) {
			return fmt.Errorf("controller reap: %w", err)
		}
		w.Stats.Reaps++
	}
	return nil
}

func openInteractions(st *session.State) []*v2.InteractionOpened {
	responded := map[string]bool{}
	var opened []*v2.InteractionOpened
	for _, ev := range st.History {
		if o := ev.GetInteractionOpened(); o != nil {
			opened = append(opened, o)
		}
		if r := ev.GetInteractionResponded(); r != nil {
			responded[r.GetInteractionId()] = true
		}
	}
	var pending []*v2.InteractionOpened
	for _, o := range opened {
		if !responded[o.GetInteractionId()] {
			pending = append(pending, o)
		}
	}
	return pending
}

func (w *World) respondOpen(ctx context.Context, sid, responder string, o *v2.InteractionOpened) error {
	w.nextInput++
	payload := []byte(`{"ok":true}`)
	sum := sha256.Sum256(payload)
	return w.svc.RespondInteraction(ctx, sid, service.InteractionResponse{
		EffectID:       o.GetInteractionId(),
		InteractionID:  o.GetInteractionId(),
		Version:        o.GetVersion(),
		ResponseID:     fmt.Sprintf("resp-%d", w.nextInput),
		Responder:      responder,
		ResponseSHA256: hex.EncodeToString(sum[:]),
	})
}

func (w *World) act(ctx context.Context) error {
	i := w.rng.IntN(len(w.sessions))
	sid := w.sessions[i]
	st, err := w.svc.Load(ctx, sid)
	if err != nil {
		if errors.Is(err, service.ErrNotFound) || errors.Is(err, session.ErrGone) {
			return nil
		}
		return err
	}
	if st.Closed != nil {
		return nil
	}
	for _, id := range slices.Sorted(maps.Keys(st.EffectStates)) {
		tr := st.EffectStates[id]
		if tr.Approval != nil && tr.Decision == nil {
			approve := w.chance(0.75)
			if err := w.svc.Decide(ctx, sid, id, approve, "end_user:"+w.users[i]); err == nil {
				if approve {
					w.Stats.Approvals++
				} else {
					w.Stats.Denials++
				}
			}
			return nil
		}
	}
	if pending := openInteractions(st); len(pending) > 0 {
		_ = w.respondOpen(ctx, sid, w.users[i]+"/sim", pending[0])
		w.Stats.InteractionResponses++
		return nil
	}
	return w.submitInput(ctx, i, sid)
}

func (w *World) submitInput(ctx context.Context, i int, sid string) error {
	w.nextInput++
	inID := fmt.Sprintf("in-%d", w.nextInput)
	kinds := []string{"hello", "[cap] echo", "[interact] confirm", "[timer] wait", "[delegate] sub"}
	if w.opts.Effects {
		kinds = []string{"hello", "[interact] confirm", "[timer] wait", "[delegate] sub"}
	}
	text := fmt.Sprintf("%s #%d", kinds[w.rng.IntN(len(kinds))], w.nextInput)
	if w.opts.LongRuns {
		text = fmt.Sprintf("[cap] long #%d", w.nextInput)
	}
	if w.chance(0.15) {
		_ = w.presence.Put(ctx, &presence.Entry{
			SessionID: sid, ConnID: fmt.Sprintf("conn-%d", i), DeviceID: "dev",
			Expires: w.clock.Now().Add(time.Minute),
		})
		w.Stats.PresenceWrites++
	}
	if w.chance(0.08) {
		_ = w.push.Register(ctx, &notify.Device{
			BusinessLine: simBusinessLine, EndUser: w.users[i], DeviceID: fmt.Sprintf("dev-%d", i), Token: "tok",
		}, w.clock.Now())
	}
	sub, err := w.svc.SubmitWithID(ctx, sid, inID, model.TextBlocks(text))
	if w.submitOverQuota(err) || w.submitModerated(err) {
		return nil
	}
	var sf *storeFault
	if errors.As(err, &sf) {
		w.Stats.UncertainRetries++
		_, retryErr := w.svc.SubmitWithID(ctx, sid, inID, model.TextBlocks(text))
		if retryErr != nil && !errors.As(retryErr, &sf) &&
			!w.submitModerated(retryErr) && !w.submitOverQuota(retryErr) &&
			!errors.Is(retryErr, session.ErrGone) && !errors.Is(retryErr, usage.ErrExceeded) &&
			!errors.Is(retryErr, service.ErrNotFound) && !errors.Is(retryErr, service.ErrConflict) {
			return retryErr
		}
		return nil
	}
	if err != nil {
		if errors.Is(err, service.ErrNotFound) || errors.Is(err, session.ErrGone) || errors.Is(err, service.ErrConflict) {
			return nil
		}
		return err
	}
	if sub.Steered {
		w.Stats.Steers++
	}
	if w.chance(0.08) {
		dup, dupErr := w.svc.SubmitWithID(ctx, sid, inID, model.TextBlocks(text))
		if dupErr == nil && dup.Duplicate {
			w.Stats.DuplicateInputs++
		}
	}
	return nil
}

func (w *World) maybeRedo(ctx context.Context) error {
	i := w.redoRNG.IntN(len(w.sessions))
	sid := w.sessions[i]
	st, err := w.svc.Load(ctx, sid)
	if err != nil || st.Closed != nil || st.Active() != nil {
		return nil
	}
	var lastExec string
	for id := range st.Executions {
		if id > lastExec {
			lastExec = id
		}
	}
	if lastExec == "" {
		return nil
	}
	w.nextRedo++
	inID := fmt.Sprintf("redo-%d", w.nextRedo)
	res, err := w.svc.Redo(ctx, sid, inID, lastExec)
	if err != nil {
		if errors.Is(err, service.ErrConflict) {
			w.Stats.RedoConflicts++
		}
		return nil
	}
	w.Stats.Redos++
	if dup, derr := w.svc.Redo(ctx, sid, inID, res.ExecID); derr == nil && dup.Duplicate {
		w.Stats.RedoDuplicates++
	}
	return nil
}

func (w *World) maintainDuesAndSchedules(ctx context.Context) error {
	if w.opts.MaintainDues {
		if err := w.promoteQueues(ctx); err != nil {
			return err
		}
	}
	if !w.opts.Schedules {
		return nil
	}
	i := w.rng.IntN(len(w.sessions))
	sid := w.sessions[i]
	if w.chance(0.4) {
		w.nextInput++
		due := w.clock.Now().Add(time.Duration(2+w.rng.IntN(6)) * time.Second)
		_, err := w.svc.CreateSchedule(ctx, sid, service.CreateScheduleRequest{
			ScheduleID: fmt.Sprintf("sch-%d", w.nextInput),
			Input:      model.TextBlocks("scheduled check"),
			TimeZone:   "UTC",
			At:         due.Format("2006-01-02T15:04:05"),
			By:         "service",
		})
		if err != nil && !w.submitModerated(err) && !errors.Is(err, session.ErrGone) &&
			!errors.Is(err, service.ErrConflict) && !errors.Is(err, service.ErrNotFound) {
			return err
		}
	}
	return nil
}

func (w *World) exerciseLifecycleAction(ctx context.Context) error {
	x := w.rng.Float64()
	switch {
	case x < 0.35:
		return w.closeSession()
	case x < 0.75:
		return w.deleteSession()
	case x < 0.90 && w.faults:
		return w.deleteAccount()
	default:
		if w.opts.Schedules {
			return w.maintainDuesAndSchedules(ctx)
		}
		return nil
	}
}

func (w *World) maybeSetTier(ctx context.Context) error {
	i := w.tierRNG.IntN(len(w.users))
	eu := w.users[i]
	if w.tierRNG.IntN(2) == 0 {
		if _, err := w.svc.PutConsent(ctx, simBusinessLine, eu, consent.Kind("health")); err == nil {
			w.Stats.ConsentsSet++
		}
		return nil
	}
	if _, err := w.svc.PutTier(ctx, simBusinessLine, eu, "pro"); err == nil {
		w.Stats.TiersSet++
	}
	return nil
}

func (w *World) promoteQueues(ctx context.Context) error {
	if d, ok := w.queue.(workqueue.Deferrer); ok {
		n, err := d.Promote(ctx, w.clock.Now().Add(d.Horizon()), 1000)
		if err != nil {
			return err
		}
		w.Stats.DuePromotions += n
	}
	return nil
}

func (w *World) lifecycleDone(ctx context.Context) (bool, error) {
	for _, sid := range slices.Concat(w.deleted, w.known()) {
		tomb, err := w.deletions.Get(ctx, sid)
		if errors.Is(err, lifecycle.ErrNotFound) {
			continue
		}
		if err != nil {
			return false, err
		}
		if tomb.CompletedAt.IsZero() {
			return false, nil
		}
	}
	for _, user := range w.deletedUsers {
		b, err := w.deletions.GetEndUser(ctx, simBusinessLine, user)
		if errors.Is(err, lifecycle.ErrNotFound) {
			continue
		}
		if err != nil {
			return false, err
		}
		if b.CompletedAt.IsZero() {
			return false, nil
		}
	}
	return true, nil
}

func (w *World) quiesce() error {
	ctx := context.Background()
	w.faults = false
	w.quotas.Limits = nil
	w.invCache = map[string]*simSessionCache{}
	idleRounds := 0
	endUsersExpired := len(w.deletedUsers) == 0
	for round := range 1000 {
		if err := w.promoteQueues(ctx); err != nil {
			return err
		}
		effectsActive := false
		if w.opts.Effects {
			if err := w.stepEffects(true); err != nil {
				return err
			}
			effectsActive = w.effectSim.active != nil || len(w.effectSim.remaining) > 0
		}
		active := false
		for _, sid := range slices.Clone(w.known()) {
			c, err := w.syncSessionCache(ctx, sid)
			if err != nil {
				return err
			}
			if len(c.events) == 0 {
				continue
			}
			st := &c.state
			if st.Closed != nil {
				continue
			}
			if st.Active() != nil {
				active = true
			}
			for _, id := range slices.Sorted(maps.Keys(st.EffectStates)) {
				tr := st.EffectStates[id]
				if tr.OutcomeKnowledge == v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING &&
					tr.CancelDisposition == v2.CancelDisposition_CANCEL_DISPOSITION_NONE {
					active = true
				}
				if tr.Approval != nil && tr.Decision == nil {
					_ = w.svc.Decide(ctx, sid, id, true, "quiesce")
				}
			}
			for _, o := range openInteractions(st) {
				_ = w.respondOpen(ctx, sid, st.Created.GetEndUser()+"/quiesce", o)
				active = true
			}
		}
		done, err := w.lifecycleDone(ctx)
		if err != nil {
			return err
		}
		if !active && !effectsActive && done && idleRounds > int(simLeaseTTL/time.Second) {
			if !endUsersExpired {
				if err := w.expireEndUserBarriers(); err != nil {
					return err
				}
				endUsersExpired = true
				idleRounds = 0
				continue
			}
			break
		}
		progress := effectsActive
		if !w.opts.Effects && active {
			_ = w.core.Reconciler(nil).Step(ctx, 8)
		}
		for i := range w.workers {
			did, err := w.workers[i].Step(ctx)
			if err != nil && !errors.Is(err, session.ErrGone) && !errors.Is(err, service.ErrConflict) && !errors.Is(err, service.ErrNotFound) {
				return fmt.Errorf("quiesce worker %d: %w", i, err)
			}
			progress = progress || did
		}
		if _, err := w.controllers[0].Step(ctx); err != nil {
			return fmt.Errorf("quiesce controller: %w", err)
		}
		didJ, err := w.stepJanitorDid(0)
		if err != nil {
			return err
		}
		progress = progress || didJ
		if round%10 == 0 {
			if err := w.janitors[0].Sweep(ctx); err != nil {
				return err
			}
		}
		if progress {
			idleRounds = 0
		} else {
			idleRounds++
		}
		w.clock.Advance(time.Second)
	}
	if err := w.drainOutbox(ctx); err != nil {
		return err
	}
	for _, sid := range w.deleted {
		events, err := eventlog.ReadAll(ctx, w.log, sid, 0)
		if err != nil {
			return err
		}
		if len(events) > 0 {
			return fmt.Errorf("quiesce: deleted session %s still has %d events", sid, len(events))
		}
	}
	return nil
}
