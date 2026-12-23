package sim

import (
	"context"
	"strings"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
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
	must(w.stores.Inbox.Put(ctx, user, id, &v2.Invoke{SessionId: sid, CallId: "call"}))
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

	const eu = "late-account"
	_, err = w.svc.DeleteEndUser(ctx, "bl", eu)
	must(err)
	must(w.janitors[0].Sweep(ctx))
	at := w.clock.Now()
	// 写方已提交数据就退出，屏障仍在宽限期内。
	_, _, err = w.stores.Dir.Register(ctx, node.Info{NodeID: "late", Scope: node.Scope{BusinessLine: "bl", EndUser: eu}})
	must(err)
	must(w.stores.Inbox.Put(ctx, eu, "late", &v2.Invoke{CallId: "late"}))
	must(w.stores.Push.Register(ctx, &notify.Device{BusinessLine: "bl", EndUser: eu, DeviceID: "late", Token: "token"}, at))
	must(w.stores.Usage.Record(ctx, &usage.Entry{ID: "late", BusinessLine: "bl", EndUser: eu, Kind: usage.Model, Cost: 7, At: at}))
	w.deletedUsers = append(w.deletedUsers, eu)
	must(w.expireEndUserBarriers())
	must(w.checkDeleted(true))
	rows, err := w.stores.Usage.Report(ctx, usage.Query{BusinessLine: "bl", From: at, To: at.Add(time.Hour), GroupBy: usage.ByEndUser})
	if err != nil || len(rows) != 1 || rows[0].Key != usage.Anonymous || rows[0].Cost != 7 {
		t.Fatalf("anonymous usage = %v, %v", rows, err)
	}
	requireCoverage(t, w.Stats, "DeletedSessionVersionsChecked")
}

// 模拟 Janitor 过早标记完成，Session 仍在已知列表中，未进入显式删除列表。
func TestCompletedDeletionFingerprintAndResidue(t *testing.T) {
	w, err := New(Options{Sessions: 1})
	if err != nil {
		t.Fatal(err)
	}
	ctx, sid := t.Context(), w.sessions[0]
	if err := w.stores.Snapshots.Put(ctx, &v2.SessionSnapshot{SessionId: sid, Seq: 1}); err != nil {
		t.Fatal(err)
	}
	if err := w.svc.Delete(ctx, sid, "end_user", ""); err != nil {
		t.Fatal(err)
	}
	pending := w.Fingerprint()
	if err := w.deletions.Complete(ctx, sid, w.clock.Now()); err != nil {
		t.Fatal(err)
	}
	if pending == w.Fingerprint() {
		t.Fatal("completion did not change fingerprint")
	}
	if err := w.CheckInvariants(); err == nil || !strings.Contains(err.Error(), "retains events") {
		t.Fatalf("expected event residue, got %v", err)
	}
	if err := w.log.Delete(ctx, sid); err != nil {
		t.Fatal(err)
	}
	if err := w.CheckInvariants(); err == nil || !strings.Contains(err.Error(), "retains snapshot") {
		t.Fatalf("expected snapshot residue, got %v", err)
	}
	before := w.Fingerprint()
	if err := w.stores.Snapshots.Delete(ctx, sid); err != nil {
		t.Fatal(err)
	}
	if before != w.Fingerprint() {
		t.Fatal("snapshot removal changed fingerprint")
	}
}
