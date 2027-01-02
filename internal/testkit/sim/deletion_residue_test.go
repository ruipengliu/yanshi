package sim

import (
	"strings"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
)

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
	must(w.stores.Inbox.PutItem(ctx, user, "dev-1", &v1.InboxItem{Item: &v1.InboxItem_Invoke{Invoke: &v1.DispatchInvoke{SessionId: sid, CallId: "call"}}}))
	must(w.stores.Inbox.Remove(ctx, user, "dev-1", "call"))
	must(w.svc.Delete(ctx, sid, "end_user", ""))
	if did, err := w.janitors[0].Step(ctx); !did || err != nil {
		t.Fatalf("Janitor Step = %v, %v", did, err)
	}
	w.deleted = append(w.deleted, sid)
	must(w.checkDeleted(true))

	const eu = "late-account"
	_, err = w.svc.DeleteEndUser(ctx, "bl", eu)
	must(err)
	must(w.janitors[0].Sweep(ctx))
	// 写方已提交数据就退出，屏障仍在宽限期内。
	_, _, err = w.stores.Nodes.Register(ctx, node.Info{NodeID: "late", Scope: node.Scope{BusinessLine: "bl", EndUser: eu}})
	must(err)
	must(w.stores.Inbox.PutItem(ctx, eu, "late", &v1.InboxItem{Item: &v1.InboxItem_Invoke{Invoke: &v1.DispatchInvoke{CallId: "late"}}}))
	w.deletedUsers = append(w.deletedUsers, eu)
	must(w.expireEndUserBarriers())
	must(w.checkDeleted(true))
	requireCoverage(t, w.Stats, "DeletedSessionVersionsChecked")
}

// 模拟 Janitor 过早标记完成，Session 仍在已知列表中，未进入显式删除列表。
func TestCompletedDeletionFingerprintAndResidue(t *testing.T) {
	w, err := New(Options{Sessions: 1})
	if err != nil {
		t.Fatal(err)
	}
	ctx, sid := t.Context(), w.sessions[0]
	if err := w.stores.Snapshots.Put(ctx, &v1.SessionSnapshot{SessionId: sid, Seq: 1}); err != nil {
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
