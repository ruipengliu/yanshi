package session_test

import (
	"context"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

// 委托交接的复制记录只做审计：字段齐全、副本在本 Session 的槽位上、来源是另一个 Session。
func TestArtifactCopiedValidation(t *testing.T) {
	const sid = "ses_v1_005_000_s"
	for _, kind := range []string{"valid", "call", "source", "artifact", "self"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			store := &session.Store{Log: memstore.New(memstore.Options{}).CoreStores().Log, Clock: clock.NewFake(time.Unix(0, 0)), IDs: ids.Sequential("e")}
			st := &session.State{SessionID: sid}
			if err := store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u", Target: &v1.TargetRef{TargetId: "t", Version: "v1"}}}}); err != nil {
				t.Fatal(err)
			}
			m := &v1.ArtifactCopied{EffectId: "call", SourceSessionId: "ses_v1_001_000_p", SourceArtifactId: "art_v1_001_src", ArtifactId: "art_v1_005_dst"}
			switch kind {
			case "call":
				m.EffectId = ""
			case "source":
				m.SourceArtifactId = ""
			case "artifact":
				m.ArtifactId = ""
			case "self":
				m.SourceSessionId = sid
			case "slot":
				m.ArtifactId = "art_v1_006_dst"
			}
			before := st.Seq
			err := store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ArtifactCopied{ArtifactCopied: m}})
			if kind == "valid" {
				if err != nil || st.Seq != before+1 {
					t.Fatalf("valid copy record: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("invalid copy record accepted")
			}
		})
	}
}
