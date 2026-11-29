package service_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/lifecycle"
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
