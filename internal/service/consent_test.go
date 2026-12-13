package service_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"yanshi/internal/agent/memory"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/lifecycle"
	"yanshi/internal/revocation"
	"yanshi/internal/service"
)

func TestSensitiveConsentManagement(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1000, 0)
	clk := clock.NewFake(now)
	stores := app.Memory(clk)
	svc := app.NewCore(stores, app.Options{Clock: clk}).Service
	const kind consent.Kind = "finance:credit-report"
	if _, err := svc.PutConsent(ctx, "bl", "u", consent.Health); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("PutConsent health while disabled = %v", err)
	}
	if _, err := svc.PutConsent(ctx, "bl", "u", "Finance"); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("PutConsent malformed kind = %v", err)
	}
	if _, err := svc.DeleteConsent(ctx, "bl", "u", "invalid/kind"); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("DeleteConsent malformed kind = %v", err)
	}

	for range 2 {
		status, err := svc.PutConsent(ctx, "bl", "u", kind)
		if err != nil || status.Kind != kind || status.GrantedAt == nil || !status.GrantedAt.Equal(now) {
			t.Fatalf("PutConsent = %+v, %v", status, err)
		}
		clk.Advance(time.Minute)
	}
	// 旧业务线可在关闭健康信息后撤回已有记录。
	if err := stores.Consents.Put(ctx, "bl", "u", consent.Health, now); err != nil {
		t.Fatal(err)
	}
	if at, err := svc.GetAuthoritativeConsent(ctx, "bl", "u", consent.Health); err != nil || !at.IsZero() {
		t.Fatalf("health read while disabled = %v, %v", at, err)
	}
	svc.HealthEnabled = func(bl string) bool { return bl == "bl" }
	if at, err := svc.GetAuthoritativeConsent(ctx, "bl", "u", consent.Health); err != nil || !at.Equal(now) {
		t.Fatalf("health read while enabled = %v, %v", at, err)
	}
	svc.HealthEnabled = nil
	if _, err := svc.DeleteConsent(ctx, "bl", "u", consent.Health); err != nil {
		t.Fatalf("DeleteConsent health while disabled = %v", err)
	}
	if at, err := stores.Consents.Get(ctx, "bl", "u", consent.Health); err != nil || !at.IsZero() {
		t.Fatalf("health consent remained in storage: %v, %v", at, err)
	}
	if at, err := svc.GetAuthoritativeConsent(ctx, "bl", "u", kind); err != nil || !at.Equal(now) {
		t.Fatalf("health withdrawal changed other consent = %v, %v", at, err)
	}
	status, err := svc.DeleteConsent(ctx, "bl", "u", kind)
	if err != nil || status.Kind != kind || status.GrantedAt != nil {
		t.Fatalf("DeleteConsent = %+v, %v", status, err)
	}
	if at, err := svc.GetAuthoritativeConsent(ctx, "bl", "u", kind); err != nil || !at.IsZero() {
		t.Fatalf("custom consent remained after withdrawal: %v, %v", at, err)
	}
}

func TestAuthoritativeConsentHonorsStorageAndDeletionBarrier(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1000, 0)
	clk := clock.NewFake(now)
	stores := app.Memory(clk)
	svc := app.NewCore(stores, app.Options{Clock: clk}).Service
	const kind consent.Kind = "finance"
	if _, err := svc.PutConsent(ctx, "bl", "u", kind); err != nil {
		t.Fatal(err)
	}
	if at, err := svc.Consents.Get(ctx, "bl", "u", kind); err != nil || !at.Equal(now) {
		t.Fatalf("prime consent cache = %v, %v", at, err)
	}
	if err := stores.Consents.Delete(ctx, "bl", "u", kind); err != nil {
		t.Fatal(err)
	}
	if at, err := svc.Consents.Get(ctx, "bl", "u", kind); err != nil || !at.Equal(now) {
		t.Fatalf("cached consent after remote withdrawal = %v, %v", at, err)
	}
	if at, err := svc.GetAuthoritativeConsent(ctx, "bl", "u", kind); err != nil || !at.IsZero() {
		t.Fatalf("authoritative consent after remote withdrawal = %v, %v", at, err)
	}
	if err := stores.Consents.Put(ctx, "bl", "u", kind, now); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
		BusinessLine: "bl", EndUser: "u", RequestID: "delete", RequestedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if at, err := svc.GetAuthoritativeConsent(ctx, "bl", "u", kind); err != nil || !at.IsZero() {
		t.Fatalf("authoritative consent while cleanup is pending = %v, %v", at, err)
	}
	if _, err := svc.PutConsent(ctx, "bl", "u", kind); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("PutConsent behind deletion barrier = %v", err)
	}
}

type consentWriteHooks struct {
	consent.Store
	afterPut     func() error
	beforeDelete func() error
}

func (s consentWriteHooks) GetAuthoritative(ctx context.Context, bl, eu string, kind consent.Kind) (time.Time, error) {
	return consent.GetAuthoritative(ctx, s.Store, bl, eu, kind)
}

func (s consentWriteHooks) Put(ctx context.Context, bl, eu string, kind consent.Kind, at time.Time) error {
	if err := s.Store.Put(ctx, bl, eu, kind, at); err != nil || s.afterPut == nil {
		return err
	}
	return s.afterPut()
}

func (s consentWriteHooks) Delete(ctx context.Context, bl, eu string, kind consent.Kind) error {
	if s.beforeDelete != nil {
		if err := s.beforeDelete(); err != nil {
			return err
		}
	}
	return s.Store.Delete(ctx, bl, eu, kind)
}

func TestHealthMemoryWithdrawalAcrossCoreCaches(t *testing.T) {
	for _, tc := range []struct {
		name       string
		noDeletion bool
	}{
		{name: "assembled"},
		{name: "without reader deletion store", noDeletion: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			now := time.Unix(1000, 0)
			clk := clock.NewFake(now)
			stores := app.Memory(clk)
			opts := app.Options{Clock: clk, HealthAllowed: func(bl string) bool { return bl == "bl" }}
			reader := app.NewCore(stores, opts)
			if tc.noDeletion {
				reader.Service.Deletions = nil
			}
			assertHits := func(want int) {
				t.Helper()
				for _, read := range []func(context.Context, string, string, string, int) ([]memory.Hit, error){
					reader.Memory.Search, reader.Memory.SearchHistory,
				} {
					hits, err := read(ctx, "u", "bl", "过敏", 5)
					if err != nil || len(hits) != want {
						t.Fatalf("health memory hits = %d, err = %v, want %d", len(hits), err, want)
					}
				}
			}
			writerStores := stores
			writerStores.Consents = consentWriteHooks{Store: stores.Consents, beforeDelete: func() error {
				at, err := stores.Consents.Get(ctx, "bl", "u", consent.Health)
				if err != nil || !at.Equal(now) {
					t.Fatalf("grant should still exist after publication of the barrier: %v, %v", at, err)
				}
				assertHits(0)
				return nil
			}}
			writer := app.NewCore(writerStores, opts)
			if _, err := writer.Service.PutConsent(ctx, "bl", "u", consent.Health); err != nil {
				t.Fatal(err)
			}
			if _, err := writer.Memory.Save(ctx, memory.SaveRequest{
				BusinessLine: "bl", EndUser: "u", Category: memory.Health, Content: "对青霉素过敏",
			}); err != nil {
				t.Fatal(err)
			}
			assertHits(1)
			if at, err := reader.Service.Consents.Get(ctx, "bl", "u", consent.Health); err != nil || !at.Equal(now) {
				t.Fatalf("prime reader cache: %v, %v", at, err)
			}
			if _, err := writer.Service.DeleteConsent(ctx, "bl", "u", consent.Health); err != nil {
				t.Fatal(err)
			}
			if at, err := reader.Service.Consents.Get(ctx, "bl", "u", consent.Health); err != nil || !at.Equal(now) {
				t.Fatalf("reader cache should still hold the old grant: %v, %v", at, err)
			}
			assertHits(0)
		})
	}
}

func TestConsentRegrantAdvancesPastWithdrawal(t *testing.T) {
	for _, tc := range []struct {
		name    string
		elapsed time.Duration
	}{
		{name: "same microsecond", elapsed: 200 * time.Nanosecond},
		{name: "clock rollback", elapsed: -time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			now := time.Unix(1000, 100)
			writerClock, readerClock := clock.NewFake(now), clock.NewFake(now.Add(tc.elapsed))
			stores := app.Memory(writerClock)
			writer := app.NewCore(stores, app.Options{Clock: writerClock}).Service
			reader := app.NewCore(stores, app.Options{Clock: readerClock}).Service
			const kind consent.Kind = "finance"
			if _, err := writer.PutConsent(ctx, "bl", "u", kind); err != nil {
				t.Fatal(err)
			}
			if _, err := writer.DeleteConsent(ctx, "bl", "u", kind); err != nil {
				t.Fatal(err)
			}
			status, err := reader.PutConsent(ctx, "bl", "u", kind)
			want := time.UnixMicro(now.UnixMicro() + 1)
			if err != nil || status.GrantedAt == nil || !status.GrantedAt.Equal(want) {
				t.Fatalf("regrant = %+v, %v, want %v", status, err, want)
			}
			if at, err := writer.GetAuthoritativeConsent(ctx, "bl", "u", kind); err != nil || !at.Equal(want) {
				t.Fatalf("authoritative regrant = %v, %v, want %v", at, err, want)
			}
			_, err = stores.Revocations.Revoke(ctx, revocation.Record{
				Key:           revocation.Key{BusinessLine: "bl", EndUser: "u", Kind: "consent", ID: string(kind)},
				MinValidEpoch: math.MaxInt64, RevokedAt: now, UpdatedAt: now,
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := reader.PutConsent(ctx, "bl", "u", kind); !errors.Is(err, service.ErrConflict) {
				t.Fatalf("regrant behind permanent barrier = %v", err)
			}
		})
	}
}

func TestPutConsentConflictsWithInterleavedWithdrawal(t *testing.T) {
	for _, tc := range []struct {
		name      string
		deleteErr error
	}{
		{name: "grant deleted"},
		{name: "only barrier committed", deleteErr: errors.New("consent store unavailable")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1000, 0))
			stores := app.Memory(clk)
			deleteStores := stores
			deleteStores.Consents = consentWriteHooks{Store: stores.Consents, beforeDelete: func() error {
				return tc.deleteErr
			}}
			deleter := app.NewCore(deleteStores, app.Options{Clock: clk}).Service
			const kind consent.Kind = "finance"
			putStores := stores
			putStores.Consents = consentWriteHooks{Store: stores.Consents, afterPut: func() error {
				// 另一个进程在登记落盘与权威读回之间撤回。
				_, err := deleter.DeleteConsent(ctx, "bl", "u", kind)
				if !errors.Is(err, tc.deleteErr) {
					t.Fatalf("interleaved withdrawal = %v, want %v", err, tc.deleteErr)
				}
				return nil
			}}
			putter := app.NewCore(putStores, app.Options{Clock: clk}).Service
			if status, err := putter.PutConsent(ctx, "bl", "u", kind); status != nil || !errors.Is(err, service.ErrConflict) {
				t.Fatalf("PutConsent during withdrawal = %+v, %v", status, err)
			}
			if at, err := putter.GetAuthoritativeConsent(ctx, "bl", "u", kind); err != nil || !at.IsZero() {
				t.Fatalf("withdrawn grant authorized = %v, %v", at, err)
			}
		})
	}
}

func TestUnconfiguredConsentRejectsRestrictedKind(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1000, 0))
	cs := consent.NewMem()
	s := &service.Service{Consents: cs, Deletions: lifecycle.NewMemDeletions()}
	if err := cs.Put(ctx, "biz", "u", consent.Health, clk.Now()); err != nil {
		t.Fatal(err)
	}
	if at, err := s.GetAuthoritativeConsent(ctx, "biz", "u", consent.Health); err != nil || !at.IsZero() {
		t.Fatalf("未装配时放行健康同意 %v，%v", at, err)
	}
	if _, err := s.PutConsent(ctx, "biz", "u", consent.Health); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("未装配时接受健康同意登记 %v", err)
	}
}
