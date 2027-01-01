package server

import (
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/spi"
)

func TestValidateArchiveRetention(t *testing.T) {
	roles := map[spi.Role]bool{spi.RoleJanitor: true}
	lines := []auth.BusinessLine{{
		Name: "bl",
		Retention: lifecycle.Retention{
			ArchiveAfterClose: time.Hour,
			DeleteAfterClose:  2 * time.Hour,
		},
	}}
	if err := validateArchiveRetention(roles, lines, false, spi.ProductionMode(true)); err == nil {
		t.Fatal("expected production fail-closed error without archive/blob support")
	}
	if err := validateArchiveRetention(roles, lines, true, spi.ProductionMode(true)); err != nil {
		t.Fatalf("unexpected error with archive/blob support: %v", err)
	}
	if err := validateArchiveRetention(roles, lines, false, spi.ProductionMode(false)); err != nil {
		t.Fatalf("expected non-prod warning-only behavior, got: %v", err)
	}
	bad := []auth.BusinessLine{{
		Name: "bl",
		Retention: lifecycle.Retention{
			ArchiveAfterClose: 2 * time.Hour,
			DeleteAfterClose:  time.Hour,
		},
	}}
	if err := validateArchiveRetention(roles, bad, true, spi.ProductionMode(false)); err == nil {
		t.Fatal("expected ordering validation error even in non-prod")
	}
}
