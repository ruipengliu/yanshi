package janitor_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/delegation"
	"github.com/ruipengliu/yanshi/internal/kernel/janitor"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func textBlocks(s string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: s}}}}
}

type env struct {
	core  *wiring.Kernel
	clk   *clock.Fake
	stors storage.CoreStores
}

func newTargets(t *testing.T, ids ...string) target.Registry {
	t.Helper()
	defs := make([]*target.Target, 0, len(ids))
	for _, id := range ids {
		defs = append(defs, &target.Target{
			BusinessLine: "bl",
			ID:           id,
			Version:      "1",
			Default:      true,
			Decider:      target.DeciderEndpoint{URL: "http://127.0.0.1:1"},
		})
	}
	reg, err := target.NewRegistry(defs...)
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

func newEnv(t *testing.T) *env {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 10, 23, 9, 0, 0, 0, time.UTC))
	stores := wiring.Memory(clk)
	core := wiring.New(stores, wiring.Options{
		Clock:   clk,
		IDs:     ids.Sequential,
		Targets: newTargets(t, "day", "project"),
		Blobs:   artifact.NewMemBlobs(),
	})
	return &env{core: core, clk: clk, stors: stores}
}

func (e *env) session(t *testing.T, targetID string) string {
	t.Helper()
	sid, err := e.core.Service.Create(context.Background(), service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: targetID})
	if err != nil {
		t.Fatal(err)
	}
	return sid
}

// drain 推进 Janitor 直到清理队列为空。
func drain(t *testing.T, j *janitor.Janitor) {
	t.Helper()
	for range 100 {
		did, err := j.Step(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if !did {
			return
		}
	}
	t.Fatal("janitor did not drain")
}

// 保留策略按执行目标覆盖：短期 Session 按覆盖关闭与删除（原因为 retention），其余 Session 按业务线的值。
func TestRetentionByTarget(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	day, project := e.session(t, "day"), e.session(t, "project")
	retention := map[string]lifecycle.Retention{"bl": {
		CloseAfterIdle: 720 * time.Hour,
		Targets:        map[string]lifecycle.Retention{"day": {CloseAfterIdle: 36 * time.Hour, DeleteAfterClose: 168 * time.Hour}},
	}}
	j := e.core.Janitor("j1", retention)

	e.clk.Advance(37 * time.Hour)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	closed := func(sid string) bool {
		x, err := e.stors.Index.Get(ctx, "u", sid)
		return err == nil && !x.ClosedAt.IsZero()
	}
	if !closed(day) || closed(project) {
		t.Fatalf("after 37h: day closed %v, project closed %v", closed(day), closed(project))
	}

	e.clk.Advance(169 * time.Hour)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	tomb, err := e.stors.Deletions.Get(ctx, day)
	if err != nil || tomb.Reason != lifecycle.ReasonRetention {
		t.Fatalf("day session tombstone = %+v, %v", tomb, err)
	}
	if gone, _ := lifecycle.Deleted(ctx, e.stors.Deletions, project); gone {
		t.Fatal("project session deleted by the short retention")
	}
}

func TestRetentionRules(t *testing.T) {
	r := lifecycle.Retention{CloseAfterIdle: time.Hour, Targets: map[string]lifecycle.Retention{
		"b": {DeleteAfterClose: 2 * time.Hour}, "a": {CloseAfterIdle: 3 * time.Hour}}}
	rules := r.Rules()
	if len(rules) != 3 || rules[0].Targets.Only != "a" || rules[1].Targets.Only != "b" || !slices.Equal(rules[2].Targets.Except, []string{"a", "b"}) {
		t.Fatalf("rules = %+v", rules)
	}
	// 覆盖整条替换：b 没有 CloseAfterIdle，不沿用业务线的值。
	if rules[1].CloseAfterIdle != 0 || rules[2].CloseAfterIdle != time.Hour || rules[2].Targets.Match("a") || !rules[2].Targets.Match("c") {
		t.Fatalf("rules = %+v", rules)
	}
	if err := (lifecycle.Retention{Targets: map[string]lifecycle.Retention{"a": {Targets: map[string]lifecycle.Retention{"b": {}}}}}).Validate(); err == nil {
		t.Fatal("accepted a nested override")
	}
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestAbsoluteDeadlineWithoutRetention(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	deadline := e.clk.Now().Add(time.Hour)
	sid, err := e.core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "day", DeleteAt: deadline})
	if err != nil {
		t.Fatal(err)
	}
	j := e.core.Janitor("deadline", nil)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if gone, _ := lifecycle.Deleted(ctx, e.stors.Deletions, sid); gone {
		t.Fatal("deleted before deadline")
	}
	e.clk.Advance(2 * time.Hour)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	drain(t, j)
	tomb, err := e.stors.Deletions.Get(ctx, sid)
	if err != nil || tomb.Reason != lifecycle.ReasonRetention || tomb.CompletedAt.IsZero() {
		t.Fatalf("deadline tombstone: %+v, %v", tomb, err)
	}
}

func TestDeletionAndDeadlineCascade(t *testing.T) {
	for _, tc := range []struct {
		reason      string
		childReason string
	}{
		{reason: lifecycle.ReasonRetention, childReason: lifecycle.ReasonRetention},
		{reason: "end_user", childReason: "parent_deleted"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			e := newEnv(t)
			ctx := context.Background()
			deadline := e.clk.Now().Add(time.Hour)
			sid, err := e.core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "day", DeleteAt: deadline})
			if err != nil {
				t.Fatal(err)
			}
			sub, err := e.core.Service.Submit(ctx, sid, textBlocks("任务"))
			if err != nil {
				t.Fatal(err)
			}
			st, err := e.core.Service.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			child, err := delegation.ChildSessionID(sid, "delegate", st.Created.GetEndUser())
			if err != nil {
				t.Fatal(err)
			}
			err = e.core.Service.Store.Commit(ctx, st,
				&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: 1}}},
				&v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
					ExecId: sub.ExecID, ExecEpoch: 1, ProposalId: "p1", StateRev: 1, ConsumedSeq: st.Seq,
					EffectIds:   []string{"delegate"},
					ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, WaitEffectIds: []string{"delegate"},
				}}},
				&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
					EffectId: "delegate", AdapterId: "child_execution", CapabilityVersion: "1", Recipient: child,
				}}},
			)
			if err != nil {
				t.Fatal(err)
			}
			d := &delegation.Delegator{Service: e.core.Service}
			if err := d.Dispatch(ctx, child, delegation.Request{
				ParentSessionID: sid, ParentExecID: sub.ExecID, EffectID: "delegate", TargetID: "project", ParamsJSON: `{"task":"任务"}`,
			}); err != nil {
				t.Fatal(err)
			}
			cs, err := e.core.Service.Load(ctx, child)
			if err != nil || !cs.Created.GetDeleteAt().AsTime().Equal(deadline) {
				t.Fatalf("child deadline: %+v, %v", cs, err)
			}
			if err := e.core.Service.Delete(ctx, sid, tc.reason, ""); err != nil {
				t.Fatal(err)
			}
			drain(t, e.core.Janitor("cascade", nil))
			tomb, err := e.stors.Deletions.Get(ctx, sid)
			if err != nil || tomb.Reason != tc.reason || tomb.CompletedAt.IsZero() {
				t.Fatalf("cascade parent: %+v, %v", tomb, err)
			}
			ctomb, err := e.stors.Deletions.Get(ctx, child)
			if err != nil || ctomb.Reason != tc.childReason || ctomb.CompletedAt.IsZero() {
				t.Fatalf("cascade child: %+v, %v", ctomb, err)
			}
		})
	}
}

func TestRetentionCanPrecedeDeadline(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	sid, err := e.core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "day", DeleteAt: e.clk.Now().Add(24 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.core.Service.Close(ctx, sid, "service", "done"); err != nil {
		t.Fatal(err)
	}
	e.clk.Advance(2 * time.Hour)
	j := e.core.Janitor("earlier", map[string]lifecycle.Retention{"bl": {DeleteAfterClose: time.Hour}})
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	drain(t, j)
	tomb, err := e.stors.Deletions.Get(ctx, sid)
	if err != nil || tomb.Reason != lifecycle.ReasonRetention || tomb.CompletedAt.IsZero() {
		t.Fatalf("retention: %+v, %v", tomb, err)
	}
}

func TestParentDeletionDuringDelegationKeepsReason(t *testing.T) {
	for _, tc := range []struct {
		reason      string
		childReason string
	}{
		{reason: lifecycle.ReasonRetention, childReason: lifecycle.ReasonRetention},
		{reason: "end_user", childReason: "parent_deleted"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			e := newEnv(t)
			ctx := context.Background()
			sid := e.session(t, "day")
			parent, err := e.core.Service.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			child, err := delegation.ChildSessionID(sid, "racing", parent.Created.GetEndUser())
			if err != nil {
				t.Fatal(err)
			}
			d := &delegation.Delegator{Service: e.core.Service, BeforeCreate: func(ctx context.Context, _ string) {
				if err := e.core.Service.Delete(ctx, sid, tc.reason, ""); err != nil {
					t.Fatal(err)
				}
			}}
			if err := d.Dispatch(ctx, child, delegation.Request{ParentSessionID: sid, EffectID: "racing", TargetID: "project", ParamsJSON: `{"task":"任务"}`}); err != nil {
				t.Fatal(err)
			}
			drain(t, e.core.Janitor("race", nil))
			tomb, err := e.stors.Deletions.Get(ctx, child)
			if err != nil || tomb.Reason != tc.childReason || tomb.CompletedAt.IsZero() {
				t.Fatalf("child race: %+v, %v", tomb, err)
			}
		})
	}
}

func TestDeleteRevokesLeaseBeforeExternalCleanupWithoutLogAppend(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	sid := e.session(t, "day")
	st, err := e.core.Store.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.core.Store.CommitAndWake(ctx, st, &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", ExecEpoch: 1, BizVersion: "v1"}}}); err != nil {
		t.Fatal(err)
	}
	lease, err := e.stors.Queue.Claim(ctx, "w", time.Minute, workqueue.Pool{})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.core.Service.Delete(ctx, sid, "end_user", ""); err != nil {
		t.Fatal(err)
	}
	// 删除记录生效后，即使是清理器也不能再尝试追加中断事件。
	oldIDs := e.core.Store.IDs
	idsUsed := 0
	e.core.Store.IDs = func() string { idsUsed++; return oldIDs() }
	checked := false
	j := e.core.Janitor("j", nil)
	j.BeforeStage = func(ctx context.Context, stage string) {
		if stage != "forget" {
			return
		}
		checked = true
		if err := e.stors.Queue.Renew(ctx, lease, time.Minute); !errors.Is(err, workqueue.ErrLeaseLost) {
			t.Errorf("worker still holds lease before device cleanup: %v", err)
		}
		if idsUsed != 0 {
			t.Errorf("allocated %d event IDs after deletion", idsUsed)
		}
	}
	drain(t, j)
	if !checked {
		t.Fatal("device cleanup was not reached")
	}
}
