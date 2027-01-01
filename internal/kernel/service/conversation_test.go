package service_test

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/memstore"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

func TestConversationRespectsRedo(t *testing.T) {
	s, sid, original := redoFixture(t)
	ctx := t.Context()
	if _, err := s.Redo(ctx, sid, "redo-id", original); err != nil {
		t.Fatal(err)
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	cold, err := session.FromSnapshot(st.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	for _, view := range []*session.State{st, cold} {
		facts, err := s.Conversation(ctx, view)
		if err != nil || len(facts) != 1 || facts[0].GetInputAccepted().GetRedoOf() != original {
			t.Fatalf("superseded input reappeared in call history: count=%d error=%v", len(facts), err)
		}
		if replies, err := s.DeliveredReplies(ctx, view, ""); !errors.Is(err, service.ErrNotFound) || replies != nil {
			t.Fatal("empty execution ID read unscoped history")
		}
		if replies, err := s.DeliveredReplies(ctx, view, original); !errors.Is(err, service.ErrConflict) || replies != nil {
			t.Fatalf("superseded speech response: %v", err)
		}
	}
}

type conversationLog struct {
	eventlog.Log
	after   uint64
	rewrite func([]*v1.Event) []*v1.Event
}

func (l conversationLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	page, err := l.Log.Read(ctx, sid, after, limit)
	if err == nil && after == l.after {
		page = l.rewrite(page)
	}
	return page, err
}

func TestConversationValidatesHistoryBeforeRelease(t *testing.T) {
	ctx := t.Context()
	s, sid, _ := redoFixture(t)
	s.Deletions = memstore.New(memstore.Options{}).CoreStores().Deletions
	s.Store.Deletions = s.Deletions
	st, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	cold, err := session.FromSnapshot(st.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	log := s.Store.Log
	for name, rewrite := range map[string]func([]*v1.Event) []*v1.Event{
		"gap": func(rows []*v1.Event) []*v1.Event { return rows[1:] },
		"foreign": func(rows []*v1.Event) []*v1.Event {
			rows[1] = proto.CloneOf(rows[1])
			rows[1].SessionId = "other"
			return rows
		},
		"missing": func([]*v1.Event) []*v1.Event { return nil },
	} {
		t.Run(name, func(t *testing.T) {
			s.Store.Log = conversationLog{Log: log, rewrite: rewrite}
			if facts, err := s.Conversation(ctx, cold); err == nil || facts != nil {
				t.Fatal("invalid page released")
			}
		})
	}
	s.Store.Log = log
	denied := service.WithAccess(ctx, func(string, string) bool { return false })
	if facts, err := s.Conversation(denied, st); !errors.Is(err, service.ErrNotFound) || facts != nil {
		t.Fatal("access denied but released")
	}
	if _, err := s.Submit(ctx, sid, testTextBlocks("next")); err != nil {
		t.Fatal(err)
	}
	if facts, err := s.Conversation(ctx, cold); !errors.Is(err, service.ErrConflict) || facts != nil {
		t.Fatalf("stale head: %v", err)
	}
	if err := s.Delete(ctx, sid, "erasure", ""); err != nil {
		t.Fatal(err)
	}
	if facts, err := s.Conversation(ctx, st); !errors.Is(err, service.ErrNotFound) || facts != nil {
		t.Fatalf("deleted conversation: %v", err)
	}
}

func TestConversationRelayPerDestination(t *testing.T) {
	ctx := t.Context()
	s, sid, _ := redoFixture(t)
	st, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	st.CreatedEnvelope = &v1.EventEnvelope{DataLabels: []string{policy.UntrustedExternal}}
	for _, allowed := range []string{"", "bl/a", "bl/" + service.ExecutionStepAudience} {
		s.Policy = &policy.Evaluator{External: preparePolicy(func(r spipolicy.Request) spipolicy.Decision {
			if r.Stage == spipolicy.StageRelay {
				return spipolicy.Decision{Allow: r.Tenant.BusinessLine == "bl" && r.Destination == allowed}
			}
			return spipolicy.Decision{Allow: true}
		})}
		for dest, check := range map[string]func(context.Context, *session.State) error{
			"bl/a":                                s.AuthorizeDecisionHistory,
			"bl/" + service.ExecutionStepAudience: s.AuthorizeStepHistory,
		} {
			err := check(ctx, st)
			if (allowed == dest && err != nil) || (allowed != dest && !errors.Is(err, policy.ErrDenied)) {
				t.Errorf("permission for %q, checked %q: %v", allowed, dest, err)
			}
		}
	}
}
