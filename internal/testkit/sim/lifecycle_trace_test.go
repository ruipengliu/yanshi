package sim

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

// retainedProbeStore 是仅供形式化验证轨迹回放使用的测试桩，
// 模拟具备 KeepOnRetention 语义但仍须执行 lifecycle.Recheck 先写后查的持久存储。
type retainedProbeStore struct {
	mu        sync.Mutex
	deletions lifecycle.Deletions
	items     map[string]map[string]bool
}

func newRetainedProbeStore(deletions lifecycle.Deletions) *retainedProbeStore {
	return &retainedProbeStore{deletions: deletions, items: map[string]map[string]bool{}}
}

func (s *retainedProbeStore) Save(ctx context.Context, sid, itemID string) error {
	s.mu.Lock()
	if s.items[sid] == nil {
		s.items[sid] = map[string]bool{}
	}
	s.items[sid][itemID] = true
	s.mu.Unlock()
	gone, err := lifecycle.Recheck(ctx, s.deletions, sid, func(context.Context) error {
		s.mu.Lock()
		delete(s.items[sid], itemID)
		if len(s.items[sid]) == 0 {
			delete(s.items, sid)
		}
		s.mu.Unlock()
		return nil
	})
	if err != nil {
		return err
	}
	if gone {
		return lifecycle.ErrNotFound
	}
	return nil
}

func (s *retainedProbeStore) Has(sid, itemID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.items[sid][itemID]
}

func (s *retainedProbeStore) HasSession(sid string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.items[sid]) > 0
}

func (s *retainedProbeStore) DeleteSession(_ context.Context, sid string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.items, sid)
	return nil
}

type traceObs struct {
	action       string
	tombstone    string
	completed    bool
	hasLog       bool
	hasIndex     bool
	data         []string
	memories     []string
	janitorStage string
}

type traceEnv struct {
	t      *testing.T
	clk    *clock.Fake
	stores wiring.Stores
	core   *wiring.Kernel
	probe  *retainedProbeStore
	pres   *presence.Mem
	sid    string

	ordToConn map[string]string
	steps     []traceObs
}

func newTraceEnv(t *testing.T) *traceEnv {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC))
	targets, err := target.NewRegistry(&target.Target{
		BusinessLine: "bl", ID: "sim", Version: "1", Default: true,
		Decider: target.DeciderEndpoint{URL: "http://sim.local"},
	})
	if err != nil {
		t.Fatal(err)
	}
	stores := wiring.Memory(clk)
	core := wiring.New(stores, wiring.Options{
		Clock:   clk,
		IDs:     ids.Sequential,
		Targets: targets,
		Blobs:   artifact.NewMemBlobs(),
		Models:  wiring.ModelOptions{Model: model.NewGateway()},
	})
	sid, err := core.Service.Create(context.Background(), service.CreateRequest{
		BusinessLine: "bl",
		EndUser:      "u",
		TargetID:     "sim",
	})
	if err != nil {
		t.Fatal(err)
	}
	return &traceEnv{
		t:         t,
		clk:       clk,
		stores:    stores,
		core:      core,
		probe:     newRetainedProbeStore(stores.Deletions),
		pres:      stores.Presence.(*presence.Mem),
		sid:       sid,
		ordToConn: map[string]string{"d1": "conn-d1", "d2": "conn-d2"},
	}
}

func (e *traceEnv) snapshot(action, janitorStage string) traceObs {
	e.t.Helper()
	ctx := context.Background()

	tombName := "none"
	completed := false
	if tomb, err := e.stores.Deletions.Get(ctx, e.sid); err == nil {
		tombName = tomb.Reason
		completed = !tomb.CompletedAt.IsZero()
	} else if !errors.Is(err, lifecycle.ErrNotFound) {
		e.t.Fatalf("deletions.Get: %v", err)
	}

	events, err := eventlog.ReadAll(ctx, e.stores.Log, e.sid, 0)
	if err != nil {
		e.t.Fatalf("eventlog.ReadAll: %v", err)
	}
	hasLog := len(events) > 0

	hasIndex := true
	if _, err := e.stores.Index.LookupSession(ctx, e.sid); errors.Is(err, lifecycle.ErrNotFound) {
		hasIndex = false
	} else if err != nil {
		e.t.Fatalf("index.LookupSession: %v", err)
	}

	entries, _, err := e.stores.Presence.List(ctx, e.sid, time.Time{})
	if err != nil {
		e.t.Fatalf("presence.List: %v", err)
	}
	connPresent := map[string]bool{}
	for _, en := range entries {
		connPresent[en.ConnID] = true
	}
	var data []string
	for _, id := range []string{"d1", "d2"} {
		if connPresent[e.ordToConn[id]] {
			data = append(data, id)
		}
	}

	var memories []string
	for _, id := range []string{"m1", "m2"} {
		if e.probe.Has(e.sid, id) {
			memories = append(memories, id)
		}
	}

	return traceObs{
		action:       action,
		tombstone:    tombName,
		completed:    completed,
		hasLog:       hasLog,
		hasIndex:     hasIndex,
		data:         data,
		memories:     memories,
		janitorStage: janitorStage,
	}
}

func (e *traceEnv) record(action, janitorStage string) {
	e.steps = append(e.steps, e.snapshot(action, janitorStage))
}

func (e *traceEnv) writePresence(id string) {
	e.t.Helper()
	ctx := context.Background()
	svc := &presence.Service{Store: e.stores.Presence, Deletions: e.stores.Deletions, Clock: e.clk}
	goneBefore, err := lifecycle.Deleted(ctx, e.stores.Deletions, e.sid)
	if err != nil {
		e.t.Fatal(err)
	}
	if err := svc.Put(ctx, &presence.Entry{
		SessionID: e.sid,
		ConnID:    e.ordToConn[id],
		DeviceID:  "dev-1",
		Expires:   e.clk.Now().Add(time.Minute),
	}); err != nil {
		e.t.Fatalf("presence.Put(%s): %v", id, err)
	}
	if goneBefore {
		e.steps = append(e.steps,
			traceObs{action: fmt.Sprintf(`ordWrite("%s")`, id), tombstone: "none", janitorStage: "SKIP_ASSERT"},
			traceObs{action: fmt.Sprintf(`ordRecheck("%s")`, id), tombstone: "none", janitorStage: "SKIP_ASSERT"},
		)
		e.record(fmt.Sprintf(`ordWithdraw("%s")`, id), "idle")
		if has, err := e.pres.HasSessionData(ctx, e.sid); has || err != nil {
			e.t.Fatalf("presence of deleted session %s survived Recheck", e.sid)
		}
		return
	}
	e.steps = append(e.steps,
		traceObs{action: fmt.Sprintf(`ordWrite("%s")`, id), tombstone: "none", janitorStage: "SKIP_ASSERT"},
	)
	e.record(fmt.Sprintf(`ordRecheck("%s")`, id), "idle")
}

func (e *traceEnv) writeMemory(id string) {
	e.t.Helper()
	ctx := context.Background()
	goneBefore, err := lifecycle.Deleted(ctx, e.stores.Deletions, e.sid)
	if err != nil {
		e.t.Fatal(err)
	}
	err = e.probe.Save(ctx, e.sid, id)
	if goneBefore {
		if !errors.Is(err, lifecycle.ErrNotFound) {
			e.t.Fatalf("late probe.Save(%s) = %v, want lifecycle.ErrNotFound", id, err)
		}
		e.steps = append(e.steps,
			traceObs{action: fmt.Sprintf(`memWrite("%s")`, id), tombstone: "none", janitorStage: "SKIP_ASSERT"},
			traceObs{action: fmt.Sprintf(`memRecheck("%s")`, id), tombstone: "none", janitorStage: "SKIP_ASSERT"},
		)
		e.record(fmt.Sprintf(`memWithdraw("%s")`, id), "idle")
		return
	}
	if err != nil {
		e.t.Fatalf("probe.Save(%s): %v", id, err)
	}
	e.steps = append(e.steps,
		traceObs{action: fmt.Sprintf(`memWrite("%s")`, id), tombstone: "none", janitorStage: "SKIP_ASSERT"},
	)
	e.record(fmt.Sprintf(`memRecheck("%s")`, id), "idle")
}

func (e *traceEnv) deleteSession(reason string) {
	e.t.Helper()
	if err := e.core.Service.Delete(context.Background(), e.sid, reason, ""); err != nil {
		e.t.Fatalf("service.Delete(%s): %v", reason, err)
	}
	e.record(fmt.Sprintf(`markDeleted("%s")`, reason), "idle")
}

func (e *traceEnv) runJanitor(id string, crashAtStage string, onCrashAfterLateWrite func()) bool {
	e.t.Helper()
	j := e.core.Janitor(id, sandbox.NewFake(), nil, 0)
	j.Data = append(j.Data, lifecycle.Holder{
		Name:            "retained_probe",
		KeepOnRetention: true,
		DeleteSession:   e.probe.DeleteSession,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	crashed := false
	j.BeforeStage = func(_ context.Context, stage string) {
		switch stage {
		case "interrupt":
			e.record("janitorClaim", "interrupt")
			if crashAtStage == "interrupt" {
				crashed = true
				cancel()
			}
		case "withdraw":
			e.record("janitorInterrupt", "sweep1")
			if crashAtStage == "withdraw" {
				crashed = true
				cancel()
			}
		case "log":
			e.record("janitorSweep1", "delete_log")
			if crashAtStage == "log" {
				crashed = true
				cancel()
			}
		case "sweep":
			e.record("janitorDeleteLog", "sweep2")
			if crashAtStage == "sweep" {
				crashed = true
				cancel()
			}
		}
	}
	did, err := j.Step(ctx)
	if crashed {
		if err == nil {
			e.t.Fatalf("expected janitor %s to abort at stage %s", id, crashAtStage)
		}
		e.record("janitorCrash", "idle")
		if onCrashAfterLateWrite != nil {
			onCrashAfterLateWrite()
		}
		e.clk.Advance(35 * time.Second)
		return true
	}
	if err != nil {
		e.t.Fatalf("janitor.Step(%s): %v", id, err)
	}
	if !did {
		e.t.Fatalf("janitor.Step(%s) reported nothing to do", id)
	}
	e.steps = append(e.steps, traceObs{action: "janitorSweep2", tombstone: "none", janitorStage: "SKIP_ASSERT"})
	e.record("janitorComplete", "idle")
	return false
}

// TestLifecycleRecheckTraceValidation 驱动真实 Go 核心服务与 Janitor 完成四条删查交错轨迹，
// 验证 Go 实现不变量；当设置环境变量 YANSHI_TRACE_OUT 时导出 Quint 回放测试文件做 Trace Validation。
func TestLifecycleRecheckTraceValidation(t *testing.T) {
	type scenario struct {
		name string
		run  func(*testing.T) *traceEnv
	}
	scenarios := []scenario{
		{
			name: "traceHardDeleteWithLateWrites",
			run: func(t *testing.T) *traceEnv {
				e := newTraceEnv(t)
				e.writePresence("d1")
				e.writeMemory("m1")
				e.deleteSession("end_user")
				e.writePresence("d2")
				e.writeMemory("m2")
				e.runJanitor("j1", "", nil)
				return e
			},
		},
		{
			name: "traceErasureKeepsPreWithdrawsLate",
			run: func(t *testing.T) *traceEnv {
				e := newTraceEnv(t)
				e.writePresence("d1")
				e.writeMemory("m1")
				e.deleteSession(lifecycle.ReasonErasure)
				e.writeMemory("m2")
				e.runJanitor("j1", "", nil)
				if !e.probe.HasSession(e.sid) {
					t.Fatalf("erasure removed pre-deletion retained item")
				}
				return e
			},
		},
		{
			name: "traceRetentionJanitorCrashRecovery",
			run: func(t *testing.T) *traceEnv {
				e := newTraceEnv(t)
				e.writePresence("d1")
				e.writeMemory("m1")
				e.deleteSession(lifecycle.ReasonRetention)
				if !e.runJanitor("j1-crash", "log", nil) {
					t.Fatal("expected crash at log stage")
				}
				e.runJanitor("j2-recover", "", nil)
				if !e.probe.HasSession(e.sid) {
					t.Fatalf("retention removed pre-deletion retained item")
				}
				return e
			},
		},
		{
			name: "traceJanitorCrashAfterLogDeleteAndLateWrite",
			run: func(t *testing.T) *traceEnv {
				e := newTraceEnv(t)
				e.writePresence("d1")
				e.deleteSession("end_user")
				if !e.runJanitor("j1-crash", "sweep", func() { e.writePresence("d2") }) {
					t.Fatal("expected crash at sweep stage")
				}
				e.runJanitor("j2-recover", "", nil)
				return e
			},
		},
	}

	var b strings.Builder
	b.WriteString("// Code generated by internal/testkit/sim/lifecycle_trace_test.go; DO NOT EDIT.\n")
	b.WriteString("module trace_replay_test {\n")
	b.WriteString("  import lifecycle_recheck.* from \"../lifecycle_recheck\"\n\n")
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			e := sc.run(t)
			last := e.steps[len(e.steps)-1]
			if !last.completed || last.hasLog || last.hasIndex || len(last.data) != 0 {
				t.Fatalf("final Go state not clean: %+v", last)
			}
			b.WriteString(renderQuintTraceRun(sc.name, e.steps))
		})
	}
	b.WriteString("}\n")
	if out := os.Getenv("YANSHI_TRACE_OUT"); out != "" {
		if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(out, []byte(b.String()), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("exported Quint trace replay file to %s", out)
	}
}

func renderQuintTraceRun(name string, steps []traceObs) string {
	var b strings.Builder
	fmt.Fprintf(&b, "  run %sTest = {\n", name)
	b.WriteString("    init\n")
	for _, st := range steps {
		fmt.Fprintf(&b, "      .then(%s)\n", st.action)
		if st.janitorStage == "SKIP_ASSERT" {
			continue
		}
		fmt.Fprintf(&b, "      .then(all {\n")
		fmt.Fprintf(&b, "        assert(tombstone == %q),\n", st.tombstone)
		fmt.Fprintf(&b, "        assert(completed == %t),\n", st.completed)
		fmt.Fprintf(&b, "        assert(hasLog == %t),\n", st.hasLog)
		fmt.Fprintf(&b, "        assert(hasIndex == %t),\n", st.hasIndex)
		fmt.Fprintf(&b, "        assert(janitorStage == %q),\n", st.janitorStage)
		fmt.Fprintf(&b, "        assert(data == %s),\n", formatQuintSet(st.data))
		fmt.Fprintf(&b, "        assert(memories == %s),\n", formatQuintSet(st.memories))
		b.WriteString("        assert(allInvariants),\n")
		b.WriteString("        stutter,\n")
		b.WriteString("      })\n")
	}
	b.WriteString("  }\n\n")
	return b.String()
}

func formatQuintSet(items []string) string {
	if len(items) == 0 {
		return "Set()"
	}
	quoted := make([]string, len(items))
	for i, s := range items {
		quoted[i] = fmt.Sprintf("%q", s)
	}
	return "Set(" + strings.Join(quoted, ", ") + ")"
}
