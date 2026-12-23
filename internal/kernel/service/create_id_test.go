package service_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func TestCreateSessionIDs(t *testing.T) {
	ctx := context.Background()
	owned, _ := ids.SessionID("specified", "u")
	foreign, _ := ids.SessionID("specified", "other")
	for _, tc := range []struct {
		name, id string
		invalid  bool
	}{
		{name: "generated"},
		{name: "specified", id: owned},
		{name: "unversioned", id: "ses_legacy", invalid: true},
		{name: "foreign", id: foreign, invalid: true},
		{name: "version", id: "ses_v2_000_000_token", invalid: true},
		{name: "malformed", id: "ses_v1_000_token", invalid: true},
		{name: "object", id: "art_v1_000_token", invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gen := ids.Sequential("id")
			consumed := 0
			store := &session.Store{Log: memlog.New(), Clock: clock.Real{}, IDs: func() string { consumed++; return gen() }}
			svc := &service.Service{Store: store, Targets: serviceTargets(t, "a")}
			sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a", SessionID: tc.id})
			if tc.invalid {
				if !errors.Is(err, service.ErrInvalid) || consumed != 0 {
					t.Fatalf("invalid ID: %s, %v, consumed %d", sid, err, consumed)
				}
				events, err := eventlog.ReadAll(ctx, store.Log, tc.id, 0)
				if err != nil || len(events) != 0 {
					t.Fatalf("invalid ID wrote events: %v, %v", events, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			wantCalls := 1
			if tc.id == "" {
				wantCalls++
				want, _ := ids.SessionID("id-1", "u")
				if sid != want {
					t.Fatalf("generated %s, want %s", sid, want)
				}
			} else if sid != tc.id {
				t.Fatalf("specified ID changed: %s", sid)
			}
			if consumed != wantCalls {
				t.Fatalf("consumed %d IDs, want %d", consumed, wantCalls)
			}
			if slot, err := ids.EndUserSlotOfSession(sid); err != nil || slot != shard.Hash("u") {
				t.Fatalf("EndUser slot: %d, %v", slot, err)
			}
		})
	}
}
