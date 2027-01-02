package janitor_test

import (
	"context"
	"slices"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

type recordingInbox struct {
	node.Inbox
	users []string
}

type reusedNodeInbox struct {
	node.Inbox
	beforePut func()
}

func (in reusedNodeInbox) PutItem(ctx context.Context, endUser, id string, item *v1.InboxItem) error {
	in.beforePut()
	return in.Inbox.PutItem(ctx, endUser, id, item)
}

func TestForgetDoesNotFollowNodeReusedByAnotherBusinessLine(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	sid := e.session(t, "day")
	sub, err := e.core.Service.Submit(ctx, sid, textBlocks("任务"))
	if err != nil {
		t.Fatal(err)
	}
	st, err := e.core.Service.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	const id = "device"
	if err := e.core.Store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: 1}}},
		&v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: sub.ExecID, ExecEpoch: 1, ProposalId: "p1", StateRev: 1, ConsumedSeq: st.Seq,
			EffectIds:   []string{"c"},
			ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, WaitEffectIds: []string{"c"},
		}}},
		&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "c", AdapterId: "node", CapabilityVersion: "1", Recipient: id,
		}}},
	); err != nil {
		t.Fatal(err)
	}
	scope := node.Scope{BusinessLine: "bl", EndUser: "u"}
	if _, _, err := e.stors.Nodes.Register(ctx, node.Info{Scope: scope, NodeID: id}); err != nil {
		t.Fatal(err)
	}
	if err := e.core.Service.Delete(ctx, sid, "end_user", ""); err != nil {
		t.Fatal(err)
	}
	j := e.core.Janitor("j", nil)
	reused := false
	j.Inbox = reusedNodeInbox{Inbox: j.Inbox, beforePut: func() {
		if _, err := e.stors.Nodes.DeleteScope(ctx, scope); err != nil {
			t.Fatal(err)
		}
		other := node.Scope{BusinessLine: "other", EndUser: scope.EndUser}
		if _, _, err := e.stors.Nodes.Register(ctx, node.Info{Scope: other, NodeID: id}); err != nil {
			t.Fatal(err)
		}
		reused = true
	}}
	drain(t, j)
	if items, version, err := e.stors.Inbox.PendingItems(ctx, scope.EndUser, id); !reused || len(items) != 0 || version == 0 || err != nil {
		t.Fatalf("reused=%v, pending=%v, version=%d, err=%v", reused, items, version, err)
	}
}

func (in *recordingInbox) RemoveSession(ctx context.Context, endUser, sid string) error {
	in.users = append(in.users, endUser)
	return in.Inbox.RemoveSession(ctx, endUser, sid)
}

func TestInboxDeletionWithAndWithoutSessionIndex(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		for _, mode := range []string{"indexed", "index_deleted", "log_deleted", "log_and_index_deleted"} {
			name := backend + "/" + mode
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				clk := clock.NewFake(time.Unix(1000, 0))
				stores := wiring.Memory(clk)
				if backend == "postgres" {
					pool, notifier := pgtest.Fresh(t)
					stores = pgwiring.Postgres(pool, notifier, clk)
				}
				in := &recordingInbox{Inbox: stores.Inbox}
				stores.Inbox = in
				core := wiring.New(stores, wiring.Options{
					Clock:   clk,
					IDs:     ids.Sequential,
					Targets: newTargets(t, "a"),
					Blobs:   artifact.NewMemBlobs(),
				})
				sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
				if err != nil {
					t.Fatal(err)
				}
				if err := in.PutItem(ctx, "u", "same", &v1.InboxItem{Item: &v1.InboxItem_Invoke{Invoke: &v1.DispatchInvoke{SessionId: sid, CallId: "c"}}}); err != nil {
					t.Fatal(err)
				}
				if err := in.PutItem(ctx, "other", "same", &v1.InboxItem{Item: &v1.InboxItem_Invoke{Invoke: &v1.DispatchInvoke{SessionId: "ses_v1_000_000_keep", CallId: "c"}}}); err != nil {
					t.Fatal(err)
				}
				if err := core.Service.Delete(ctx, sid, "end_user", ""); err != nil {
					t.Fatal(err)
				}
				if mode != "indexed" {
					// 索引丢失时先用投影；两者都已删的旧状态才走离线恢复。
					if mode == "log_deleted" || mode == "log_and_index_deleted" {
						if err := stores.Log.Delete(ctx, sid); err != nil {
							t.Fatal(err)
						}
					}
					if mode != "log_deleted" {
						if err := stores.Index.Delete(ctx, "u", sid); err != nil {
							t.Fatal(err)
						}
					}
				}
				j := core.Janitor("j", nil)
				j.BeforeStage = func(ctx context.Context, stage string) {
					if stage == "sweep" {
						// 第一遍清扫后到达的投递仍须由第二遍撤回。
						if err := in.PutItem(ctx, "u", "same", &v1.InboxItem{Item: &v1.InboxItem_Invoke{Invoke: &v1.DispatchInvoke{SessionId: sid, CallId: "late"}}}); err != nil {
							t.Fatal(err)
						}
					}
				}
				drain(t, j)
				want := []string{"u", "u"}
				if mode == "log_and_index_deleted" {
					want = []string{"", ""}
				}
				if !slices.Equal(in.users, want) {
					t.Fatalf("sweep users = %v, want %v", in.users, want)
				}
				if items, _, err := in.PendingItems(ctx, "u", "same"); err != nil || len(items) != 0 {
					t.Fatalf("deleted session inbox: %v, %v", items, err)
				}
				if items, _, err := in.PendingItems(ctx, "other", "same"); err != nil || len(items) != 1 || items[0].GetInvoke().GetSessionId() != "ses_v1_000_000_keep" {
					t.Fatalf("other end user inbox: %v, %v", items, err)
				}
				if tomb, err := stores.Deletions.Get(ctx, sid); err != nil || tomb.CompletedAt.IsZero() {
					t.Fatalf("deletion incomplete: %+v, %v", tomb, err)
				}
			})
		}
	}
}
