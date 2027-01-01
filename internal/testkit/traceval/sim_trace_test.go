package traceval

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/testkit/sim"
)

// TestSimTracesSatisfyTLAInvariants 在多组故障注入种子下驱动真实模拟世界（含并发 Worker、
// 崩溃、丢回执、端用户/会话墓碑与效果对账），验证全轨迹满足 CheckInvariants 中对应的
// ExecutionBarrier、EventLogTombstone、OutboxWatermark 与 EffectLifecycle 不变量。
func TestSimTracesSatisfyTLAInvariants(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		opts sim.Options
	}{
		{"core_faults_seed11", sim.Options{Seed: 11, Workers: 3, Sessions: 3, Ticks: 350, Faults: true, KeyedCreates: true}},
		{"core_faults_seed29", sim.Options{Seed: 29, Workers: 3, Sessions: 3, Ticks: 350, Faults: true, KeyedCreates: true}},
		{"effects_faults_seed17", sim.Options{Seed: 17, Workers: 3, Sessions: 2, Ticks: 400, Faults: true, Effects: true}},
		{"effects_faults_seed43", sim.Options{Seed: 43, Workers: 3, Sessions: 2, Ticks: 400, Faults: true, Effects: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w, err := sim.New(tc.opts)
			if err != nil {
				t.Fatal(err)
			}
			if err := w.Run(); err != nil {
				t.Fatalf("sim trace invariant violation: %v", err)
			}
		})
	}
}
