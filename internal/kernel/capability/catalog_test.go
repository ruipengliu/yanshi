package capability_test

import (
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/node/pgnode"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestDeviceToolRequiresApprovalUnlessExplicitlyLowRisk(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		checkDeviceApproval(t, memstore.New(memstore.Options{Now: (clock.Real{}).Now}).CoreStores().Nodes)
	})
	t.Run("postgres", func(t *testing.T) {
		pool, notifier := pgtest.Fresh(t)
		checkDeviceApproval(t, pgnode.NewDirectory(pool, notifier, clock.Real{}))
	})
}

func checkDeviceApproval(t *testing.T, dir node.Directory) {
	t.Helper()
	for _, tc := range []struct {
		risk v1.Risk
		want bool
	}{
		{v1.Risk_RISK_LOW, false},
		{v1.Risk_RISK_HIGH, true},
		{v1.Risk_RISK_UNSPECIFIED, true},
		{v1.Risk(99), true},
	} {
		t.Run(tc.risk.String(), func(t *testing.T) {
			scope := node.Scope{BusinessLine: "bl", EndUser: "u"}
			// 直接写入目录，模拟握手校验上线前已登记的设备。
			_, _, err := dir.Register(t.Context(), node.Info{NodeID: "n", Label: "pc", Scope: scope,
				Capabilities: []*v1.CapabilitySpec{{Name: "probe", Risk: tc.risk}}})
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
