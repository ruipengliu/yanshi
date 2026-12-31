package capability_test

import (
	"context"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func blockText(blocks []*v1.ContentBlock) string {
	var out string
	for _, b := range blocks {
		out += b.GetText().GetText()
	}
	return out
}

func TestClockNowDefaultZone(t *testing.T) {
	now := time.Date(2026, 10, 30, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, args string
		want       *time.Location
	}{
		{"explicit-utc", `{"tz":"UTC"}`, time.UTC},
		{"explicit-shanghai", `{"tz":"Asia/Shanghai"}`, time.FixedZone("Shanghai", 8*3600)},
		{"default", `{}`, time.UTC},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inv := capability.Invocation{Arguments: tc.args}
			out, err := capability.ClockNow(clock.NewFake(now)).Invoke(context.Background(), inv)
			if err != nil || blockText(out) != now.In(tc.want).Format(time.RFC3339+" Monday") {
				t.Fatalf("clock = %q, %v", blockText(out), err)
			}
		})
	}
}

func TestClockNowReadOnly(t *testing.T) {
	if !capability.ClockNow(clock.NewFake(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))).Spec().ReadOnly {
		t.Fatal("clock_now must provide read-only evidence")
	}
	if (capability.Spec{Idempotent: true, Risk: v1.Risk_RISK_LOW}).ReadOnly {
		t.Fatal("low risk and idempotence do not prove read-only")
	}
}
