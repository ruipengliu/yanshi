package service_test

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/model"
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
	rewrite func([]*v2.Event) []*v2.Event
}

func (l conversationLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v2.Event, error) {
	page, err := l.Log.Read(ctx, sid, after, limit)
	if err == nil && after == l.after {
		page = l.rewrite(page)
	}
	return page, err
}

func TestConversationValidatesHistoryBeforeRelease(t *testing.T) {
	ctx := t.Context()
	s, sid, _ := redoFixture(t)
	s.Deletions = lifecycle.NewMemDeletions()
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
	for name, rewrite := range map[string]func([]*v2.Event) []*v2.Event{
		"gap": func(rows []*v2.Event) []*v2.Event { return rows[1:] },
		"foreign": func(rows []*v2.Event) []*v2.Event {
			rows[1] = proto.CloneOf(rows[1])
			rows[1].SessionId = "other"
			return rows
		},
		"missing": func([]*v2.Event) []*v2.Event { return nil },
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
	if _, err := s.Submit(ctx, sid, model.TextBlocks("next")); err != nil {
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
	st.CreatedEnvelope = &v2.EventEnvelope{DataLabels: []string{policy.UntrustedExternal}}
	for _, allowed := range []string{"", "bl/a", "bl/model-gateway"} {
		s.AcceptRelay = func(_ context.Context, line, dest string) (bool, error) { return line == "bl" && dest == allowed, nil }
		for dest, check := range map[string]func(context.Context, *session.State) error{
			"bl/a": s.AuthorizeDecisionHistory, "bl/model-gateway": s.AuthorizeModelHistory,
		} {
			err := check(ctx, st)
			if (allowed == dest && err != nil) || (allowed != dest && !errors.Is(err, policy.ErrDenied)) {
				t.Errorf("permission for %q, checked %q: %v", allowed, dest, err)
			}
		}
	}
}
