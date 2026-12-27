package revocation_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
)

type authorityHook func(context.Context, string, string, []summary.SourceVersion) (bool, string, error)

func (f authorityHook) IsRevoked(ctx context.Context, bl, eu string, src []summary.SourceVersion) (bool, string, error) {
	return f(ctx, bl, eu, src)
}

func TestAuthorityChangesDuringAdditionalCheck(t *testing.T) {
	for _, action := range []string{"withdraw", "delete", "invalid", "already_deleted", "mutate", "provider_error"} {
		t.Run(action, func(t *testing.T) {
			store := revocation.NewMem()
			d := lifecycle.NewMemDeletions()
			input := summary.SourceVersion{Kind: "input", ID: "a", Epoch: 2}
			versions := []summary.SourceVersion{input}
			var calls int
			del := func() {
				if _, err := d.MarkEndUser(t.Context(), &lifecycle.EndUserTombstone{BusinessLine: "bl", EndUser: "user", RequestedAt: time.Now(), RequestID: "remove"}); err != nil {
					t.Fatal(err)
				}
			}
			fault := errors.New("authority unavailable")
			check := revocation.Checker{Store: store, Deletions: d, Additional: authorityHook(func(ctx context.Context, bl, eu string, sources []summary.SourceVersion) (bool, string, error) {
				calls++
				switch action {
				case "withdraw", "mutate":
					now := time.Now()
					if _, err := store.Revoke(ctx, revocation.Record{Key: revocation.Key{BusinessLine: bl, EndUser: eu, Kind: input.Kind, ID: input.ID}, MinValidEpoch: 3, RevokedAt: now, UpdatedAt: now, Reason: "withdrawn"}); err != nil {
						t.Fatal(err)
					}
					if action == "mutate" {
						sources[0].ID = "unrelated"
					}
				case "delete":
					del()
				case "provider_error":
					return false, "", fault
				}
				return false, "", nil
			})}
			if action == "invalid" {
				versions = append(versions, summary.SourceVersion{Kind: "input", ID: "b", Epoch: math.MaxUint64})
			}
			if action == "already_deleted" {
				del()
			}
			blocked, reason, err := check.CheckAuthoritative(t.Context(), "bl", "user", versions)
			if versions[0] != input {
				t.Error("additional check mutated the authoritative dependency list")
			}
			switch action {
			case "invalid":
				if !errors.Is(err, revocation.ErrInvalid) || calls != 0 {
					t.Errorf("invalid request: calls=%d err=%v", calls, err)
				}
			case "provider_error":
				if !errors.Is(err, fault) || calls != 1 {
					t.Errorf("fault: calls=%d err=%v", calls, err)
				}
			default:
				wantCalls := 1
				if action == "already_deleted" {
					wantCalls = 0
				}
				if !blocked || err != nil || reason == "" || calls != wantCalls {
					t.Errorf("action=%s blocked=%v reason=%q calls=%d err=%v", action, blocked, reason, calls, err)
				}
			}
		})
	}
}

// 批量存储可能排序、去重或复用入参。版本与拒绝理由必须按原始来源匹配。
type rearrangingStore struct {
	revocation.Store
	calls int
}

func (s *rearrangingStore) Barriers(ctx context.Context, bl, eu string, refs []revocation.Ref, d lifecycle.EndUserDeletions) (revocation.BarrierSet, error) {
	s.calls++
	result, err := s.Store.Barriers(ctx, bl, eu, refs, d)
	if len(refs) == 2 {
		refs[0], refs[1] = refs[1], refs[0]
		if s.calls == 1 && len(result.Sources) == 0 {
			clear(refs)
		}
	}
	return result, err
}

func TestReorderedBarrierLookupPreservesVersion(t *testing.T) {
	for _, mode := range []string{"before", "during"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			s := &rearrangingStore{Store: revocation.NewMem()}
			c := revocation.Checker{Store: s, Deletions: lifecycle.NewMemDeletions()}
			versions := []summary.SourceVersion{{Kind: "input", ID: "z", Epoch: 1}, {Kind: "input", ID: "a", Epoch: 20}}
			withdraw := func() {
				now := time.Now()
				if _, err := s.Revoke(ctx, revocation.Record{Key: revocation.Key{BusinessLine: "bl", EndUser: "eu", Kind: "input", ID: "z"}, MinValidEpoch: 2, RevokedAt: now, UpdatedAt: now, Reason: "withheld"}); err != nil {
					t.Fatal(err)
				}
			}
			wantCalls := 1
			if mode == "before" {
				withdraw()
			} else {
				wantCalls = 2
				c.Additional = authorityHook(func(context.Context, string, string, []summary.SourceVersion) (bool, string, error) {
					withdraw()
					return false, "", nil
				})
			}
			blocked, reason, err := c.CheckAuthoritative(ctx, "bl", "eu", versions)
			if err != nil || !blocked || reason != "withheld" || s.calls != wantCalls {
				t.Fatalf("blocked=%v reason=%q calls=%d err=%v", blocked, reason, s.calls, err)
			}
		})
	}
}
