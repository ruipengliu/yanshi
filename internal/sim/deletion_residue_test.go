package sim

import (
	"context"
	"testing"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/l1/memory"
	"yanshi/internal/node"
	"yanshi/internal/notify"
	"yanshi/internal/presence"
	"yanshi/internal/sandbox"
	"yanshi/internal/usage"
)

// lateWorkspaceStop 用保留的工作区模拟 Stop 在最终 Destroy 之后提交的归档。
type lateWorkspaceStop struct {
	sandbox.Provider
	beforeCommit func() error
}

func (p lateWorkspaceStop) Stop(ctx context.Context, id string) error {
	if err := p.beforeCommit(); err != nil {
		return err
	}
	if err := p.Provider.Ensure(ctx, id); err != nil {
		return err
	}
	if err := p.Provider.Stop(ctx, id); err != nil {
		return err
	}
	return sandbox.ErrStopConflict
}

func TestDeletionResidueInterleavings(t *testing.T) {
	w, err := New(Options{Sessions: 1})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	sid, user := w.sessions[0], w.users[0]
	id := sandbox.NodeID(sid)
	must(w.provider.Ensure(ctx, id))
	must(w.activity.Touch(ctx, id, w.clock.Now()))
	must(w.stores.Inbox.Put(ctx, user, id, &v1.Invoke{SessionId: sid, CallId: "call"}))
	must(w.stores.Inbox.Remove(ctx, user, id, "call"))
	must(w.stores.Presence.Put(ctx, &presence.Entry{SessionID: sid, ConnID: "conn", Expires: w.clock.Now().Add(time.Minute)}))
	must(w.stores.Presence.Remove(ctx, sid, "conn"))
	w.clock.Advance(time.Hour)
	c := w.newController()
	c.Provider = lateWorkspaceStop{Provider: w.provider, beforeCommit: func() error {
		must(w.svc.Delete(ctx, sid, "end_user", ""))
		if did, err := w.janitors[0].Step(ctx); !did || err != nil {
			t.Fatalf("Janitor Step = %v, %v", did, err)
		}
		w.deleted = append(w.deleted, sid)
		must(w.checkDeleted(false))
		return nil
	}}
	must(c.Reap(ctx))
	if len(w.deleted) != 1 {
		t.Fatal("Stop did not reach its commit gate")
	}
	must(w.checkDeleted(true))
	w.Stats.LateSandboxArchivesWithdrawn++

	const eu = "late-account"
	_, err = w.svc.DeleteEndUser(ctx, "bl", eu)
	must(err)
	must(w.janitors[0].Sweep(ctx))
	at := w.clock.Now()
	// 写方已提交数据就退出，屏障仍在宽限期内。
	_, _, err = w.stores.Dir.Register(ctx, node.Info{NodeID: "late", Scope: node.Scope{BusinessLine: "bl", EndUser: eu}})
	must(err)
	must(w.stores.Inbox.Put(ctx, eu, "late", &v1.Invoke{CallId: "late"}))
	must(w.stores.Memories.Put(ctx, &memory.Memory{ID: "late", BusinessLine: "bl", EndUser: eu, Category: memory.Profile, CreatedAt: at, UpdatedAt: at}, nil))
	must(w.stores.Memories.RecordAccess(ctx, []memory.Access{{MemoryID: "late", EndUser: eu, Owner: "bl", Reader: "bl",
		SessionID: sid, RunID: "r", At: at, InternalRead: true}}))
	must(w.stores.Push.Register(ctx, &notify.Device{BusinessLine: "bl", EndUser: eu, DeviceID: "late", Token: "token"}, at))
	must(w.stores.Usage.Record(ctx, &usage.Entry{ID: "late", BusinessLine: "bl", EndUser: eu, Kind: usage.Model, Cost: 7, At: at}))
	w.deletedUsers = append(w.deletedUsers, eu)
	must(w.expireEndUserBarriers())
	must(w.checkDeleted(true))
	rows, err := w.stores.Usage.Report(ctx, usage.Query{BusinessLine: "bl", From: at, To: at.Add(time.Hour), GroupBy: usage.ByEndUser})
	if err != nil || len(rows) != 1 || rows[0].Key != usage.Anonymous || rows[0].Cost != 7 {
		t.Fatalf("anonymous usage = %v, %v", rows, err)
	}
	w.Stats.EndUserGraceDataSwept++
	requireCoverage(t, w.Stats, "LateSandboxArchivesWithdrawn", "EndUserGraceDataSwept", "DeletedSessionVersionsChecked")
}
