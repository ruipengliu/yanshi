package capability_test

import (
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/node/pgnode"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestDeviceToolRequiresApprovalUnlessExplicitlyLowRisk(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		checkDeviceApproval(t, node.NewMemDirectory(clock.Real{}))
	})
	t.Run("postgres", func(t *testing.T) {
		pool, notifier := pgtest.Fresh(t)
		checkDeviceApproval(t, pgnode.NewDirectory(pool, notifier, clock.Real{}))
	})
}

func checkDeviceApproval(t *testing.T, dir node.Directory) {
	t.Helper()
	for _, tc := range []struct {
		risk v2.Risk
		want bool
	}{
		{v2.Risk_RISK_LOW, false},
		{v2.Risk_RISK_HIGH, true},
		{v2.Risk_RISK_UNSPECIFIED, true},
		{v2.Risk(99), true},
	} {
		t.Run(tc.risk.String(), func(t *testing.T) {
			scope := node.Scope{BusinessLine: "bl", EndUser: "u"}
			// 直接写入目录，模拟握手校验上线前已登记的设备。
			_, _, err := dir.Register(t.Context(), node.Info{NodeID: "n", Label: "pc", Scope: scope,
				Capabilities: []*v2.CapabilitySpec{{Name: "probe", Risk: tc.risk}}})
			if err != nil {
				t.Fatal(err)
			}
			cat := capability.Catalog{Nodes: dir}
			tool, err := cat.Resolve(t.Context(), capability.Target{Scope: scope}, []string{"device:*"}, "pc__probe")
			if err != nil || tool == nil {
				t.Fatalf("Resolve = %v, %v", tool, err)
			}
			if got := tool.RequiresApproval(); got != tc.want {
				t.Fatalf("RequiresApproval = %v, want %v", got, tc.want)
			}
		})
	}
}
