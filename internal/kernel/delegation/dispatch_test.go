package delegation_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/delegation"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

type targetSelector struct{ target.Registry }

func (t targetSelector) SelectTarget(bl, id, version string) (*v1.TargetRef, error) {
	if version == "" {
		v, err := t.DefaultVersion(bl, id)
		if err != nil {
			return nil, err
		}
		version = v
	}
	entry, err := t.Resolve(bl, id, version)
	if err != nil {
		return nil, err
	}
	return &v1.TargetRef{TargetId: entry.ID, Version: entry.Version}, nil
}

func (t targetSelector) AllowsTarget(bl, id string) bool {
	return t.Allows(bl, id)
}

func singleTarget(t *testing.T, id string) service.TargetSelector {
	t.Helper()
	reg, err := target.NewRegistry(&target.Target{
		BusinessLine: "bl",
		ID:           id,
		Version:      "1",
		Default:      true,
		Decider:      target.DeciderEndpoint{URL: "http://127.0.0.1:1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return targetSelector{reg}
}

func TestDispatchUsesParentEndUserAndRetriesSameChild(t *testing.T) {
	ctx := context.Background()
	// 父 Session 由平台生成或由调用方指定（带版本、与 EndUser 匹配），两种情况的派生都一致。
	for _, specified := range []bool{false, true} {
		stores := wiring.Memory(clock.Real{})
		store := &session.Store{Log: stores.Log, SessionTx: stores.SessionTx, Clock: clock.Real{}, IDs: ids.Sequential("id")}
		svc := &service.Service{Store: store, Targets: singleTarget(t, "a"), Index: stores.Index, Deletions: stores.Deletions, InputAcceptances: stores.InputIndex}
		req := service.CreateRequest{BusinessLine: "bl", EndUser: "real-user", TargetID: "a"}
		if specified {
			var err error
			if req.SessionID, err = ids.SessionID("specified", req.EndUser); err != nil {
				t.Fatal(err)
			}
		}
		parent, err := svc.Create(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		child, err := delegation.ChildSessionID(parent, "external", req.EndUser)
		if err != nil {
			t.Fatal(err)
		}
		d := &delegation.Delegator{Service: svc}
		dreq := delegation.Request{ParentSessionID: parent, ParentExecID: "exec", EffectID: "external", TargetID: "a", ParamsJSON: `{"task":"work","context":"background notes"}`}
		for range 2 {
			if err := d.Dispatch(ctx, child, dreq); err != nil {
				t.Fatal(err)
			}
		}
		st, err := store.Load(ctx, child)
		if err != nil || st.Created.GetEndUser() != req.EndUser || st.Created.GetBusinessLine() != req.BusinessLine || st.Created.GetParent().GetSessionId() != parent {
			t.Fatalf("child ownership: %+v, %v", st, err)
		}
		events, err := eventlog.ReadAll(ctx, store.Log, child, 0)
		if err != nil {
			t.Fatal(err)
		}
		creates, inputs := 0, 0
		var blocks []*v1.ContentBlock
		for _, e := range events {
			if e.GetSessionCreated() != nil {
				creates++
			}
			if in := e.GetInputAccepted(); in != nil {
				inputs++
				blocks = in.GetInput()
			}
		}
		if creates != 1 || inputs != 1 {
			t.Fatalf("retry created %d sessions and %d inputs", creates, inputs)
		}
		if len(blocks) != 2 || blocks[0].GetText().GetText() != "work" ||
			blocks[1].GetContext().GetSchemaUri() != delegation.ContextSchemaURI ||
			blocks[1].GetContext().GetMediaType() != "text/plain; charset=utf-8" ||
			string(blocks[1].GetContext().GetData()) != "background notes" {
			t.Fatalf("delegated input blocks = %+v", blocks)
		}
		// 伪造的路由目标不能改掉从父投影读取的归属，即使目标是语法合法的新 ID。
		foreign, _ := ids.SessionID("foreign", "other-user")
		if err := d.Dispatch(ctx, foreign, dreq); !errors.Is(err, service.ErrInvalid) {
			t.Fatalf("foreign target accepted: %v", err)
		}
		if st, err := store.Load(ctx, foreign); err != nil || st.Created != nil {
			t.Fatalf("foreign child was created: %+v, %v", st, err)
		}
	}
}

// 委托点名的工件须属于父 Session：别的 Session 的工件与不存在的一样，不创建子 Session，也不复制。
func TestDispatchRejectsForeignArtifact(t *testing.T) {
	ctx := context.Background()
	stores := wiring.Memory(clock.Real{})
	store := &session.Store{Log: stores.Log, SessionTx: stores.SessionTx, Clock: clock.Real{}, IDs: ids.Sequential("id")}
	svc := &service.Service{Store: store, Targets: singleTarget(t, "a"), Index: stores.Index, Deletions: stores.Deletions}
	arts := &artifact.Service{Meta: memstore.New(memstore.Options{}).CoreStores().ArtifactMeta, Blobs: artifact.NewMemBlobs(), IDs: ids.Sequential("art"), Clock: clock.Real{}}
	parent, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	other, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := arts.Put(ctx, other, "x.txt", "text/plain", strings.NewReader("x"))
	if err != nil {
		t.Fatal(err)
	}
	child, err := delegation.ChildSessionID(parent, "call", "u")
	if err != nil {
		t.Fatal(err)
	}
	d := &delegation.Delegator{Service: svc, Artifacts: arts}
	dreq := delegation.Request{ParentSessionID: parent, ParentExecID: "exec", EffectID: "call", TargetID: "a",
		ParamsJSON: `{"task":"work","artifacts":["artifact://` + foreign.ID + `"]}`}
	if err := d.Dispatch(ctx, child, dreq); err != nil {
		t.Fatal(err)
	}
	if st, err := store.Load(ctx, child); err != nil || st.Created != nil {
		t.Fatalf("child created for a foreign artifact: %+v, %v", st, err)
	}
	if list, _ := arts.List(ctx, child); len(list) != 0 {
		t.Fatalf("foreign artifact copied: %+v", list)
	}
}
