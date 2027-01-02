// Package sim 是纯 L0 yanshi.v1 确定性模拟测试框架。
//
// 每个 World 内的组件共享虚拟时钟，独立子系统使用从种子派生的独立随机流，并在单 goroutine 中
// 按随机交错推进 Worker、Janitor 与客户端，同时注入存储故障、崩溃与网络丢包。同一种子必然产生同一条执行轨迹。
package sim

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	rand "math/rand/v2"
	"net/http"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/janitor"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	nodesdk "github.com/ruipengliu/yanshi/sdk/go/node"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

type simRelayPolicy struct{}

func (simRelayPolicy) Evaluate(_ context.Context, req spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
	if req.Stage == spipolicy.StageRelay {
		return spipolicy.Decision{Allow: req.Tenant.BusinessLine == simBusinessLine}, nil
	}
	return base, nil
}

func textBlocks(s string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: s}}}}
}

// Stores 是模拟使用的纯 L0 存储集合（wiring.Stores）；默认为内存实现。
type Stores = wiring.Stores

const (
	simBusinessLine       = "bl"
	simEffectBusinessLine = "bl-effect"
	simTargetID           = "sim"
	simChildTargetID      = "sim-child"
	simDeciderURL         = "http://sim.decider.local"
	simLeaseTTL           = 10 * time.Second
	interactiveWkr        = "wi"
)

// Options 控制模拟规模、随机种子、故障开关与独立场景开关。
type Options struct {
	NewStores    func(c clock.Clock) Stores
	Seed         uint64
	Workers      int
	Sessions     int
	Ticks        int
	Faults       bool
	LongRuns     bool
	Schedules    bool
	Redo         bool
	KeyedCreates bool
	MaintainDues bool
	Effects      bool
	Archives     bool
	tracer       *tracing.Tracer
}

// Stats 统计模拟覆盖到的内核路径，防止模拟空转。
type Stats struct {
	ArchiveCompactions, ArchiveFaults, ArchiveDeletes                                    int
	OutboxReads, OutboxConsumerCrashes, OutboxRedeliveries, OutboxConsumed, OutboxPruned int
	OutboxExecutionCompleted, OutboxExecutionFailed, OutboxApprovals                     int
	OutboxSessionClosed, OutboxSessionDeleted                                            int
	OutboxEffectUnknown, OutboxEffectReconciled, OutboxEffectAfterClose                  int
	OutboxOutputDelivered, OutboxOutputBlocked, OutboxInteractionPending                 int

	EffectsProposed, EffectsDispatched, EffectsSucceeded, EffectsUnknown                           int
	EffectsCancelled, EffectsReconciled, EffectsAfterClose, EffectLateRejectedOnTombstone          int
	EffectsRepliesLost, EffectsWorkerCrashes, EffectsTakeovers                                     int
	EffectsRecoveredByQuery, EffectsKeyedRetries, EffectsPolls, EffectsCancelCalls, EffectsExpired int
	EffectsApprovalExpired, EffectsNodeUnknown, EffectsNodeReplay                                  int

	Executions, Steers, Interrupts, Crashes, Takeovers, Retried, Failed int
	DeciderFaults, ProposalsAccepted, LocalCapabilities                 int
	Approvals, Denials, Interactions, InteractionResponses              int
	Redos, RedoConflicts, RedoDuplicates                                int
	FarParks, DuePromotions                                             int

	Closes, Deletions, JanitorCrashes, DeletionsCompleted int
	DeletedSessionVersionsChecked                         int
	CreateRepliesLost, CreateReplays, CreateDeletionRaces int
	CreateEndUserDeletionRaces                            int

	StoreFaults, WakeFaults, UncertainRetries, CatalogFaults, ResumedClaims int
	AccountDeletions, EndUserBarrierWithdrawn                               int
	SchedulesFired, SchedulesSkipped, SchedulesCancelled                    int
	GracefulStops, Handoffs                                                 int
	DuplicateInputs                                                         int
	Delegations, DelegationResults, ArtifactHandoffs                        int
}

type simNode struct {
	id     string
	hello  *v1.Hello
	exec   *nodesdk.Executor
	ledger *nodesdk.MemLedger
	conn   *node.Conn
}

// World 封装一个确定性单 goroutine 模拟世界。
type World struct {
	opts         Options
	stores       Stores
	rng          *rand.Rand
	effectRNG    *rand.Rand
	redoRNG      *rand.Rand
	archiveRNG   *rand.Rand
	archiveBlobs *simArchiveBlobs
	clock        *clock.Fake
	log          eventlog.Log
	store        *session.Store
	queue        workqueue.Queue
	core         *wiring.Kernel
	svc          *service.Service
	targets      *target.MemRegistry
	hub          *node.Hub
	nodes        []*simNode
	effectSim    effectSimulation

	artifacts    *artifact.Service
	index        lifecycle.Index
	deletions    lifecycle.Deletions
	janitorQueue workqueue.Queue

	users        []string
	deletedUsers []string
	generation   int
	janitors     []*janitor.Janitor
	nextJ        int
	deleted      []string
	closed       []string
	keyedCreates []keyedCreateCheck
	workers      []*runtime.Worker
	nextW        int
	sessions     []string
	children     []string
	parentOf     map[string]string
	nextInput    int
	nextRedo     int

	observedRuns      map[string]int
	observedEnvelopes map[string]bool
	outboxConsumer    outboxConsumer
	prunedEnvelopes   map[string]bool
	invCache          map[string]*simSessionCache
	invGen            uint64
	invSyncing        bool
	verifiedDeleted   map[string]bool

	faults             bool
	afterEnqueue       func() error
	endUserWriteHook   func() error
	endUserWriteBefore bool
	crash              func()
	violations         []string
	poolViolation      error
	decider            *simDecider
	Stats              Stats
	Trace              []string
}

func (w *World) chance(p float64) bool { return w.rng.Float64() < p }
func (w *World) tracef(format string, args ...any) {
	w.Trace = append(w.Trace, fmt.Sprintf("[%s] ", w.clock.Now().Format("15:04:05"))+fmt.Sprintf(format, args...))
}
func (w *World) interleave() error {
	hook := w.afterEnqueue
	if hook == nil {
		return nil
	}
	w.afterEnqueue = nil
	defer func() { w.afterEnqueue = hook }()
	return hook()
}

// New 创建并初始化一个确定性纯 L0 模拟世界。
func New(opts Options) (*World, error) {
	if opts.Workers <= 0 {
		opts.Workers = 3
	}
	if opts.Sessions <= 0 {
		opts.Sessions = 3
	}
	if opts.Ticks <= 0 {
		opts.Ticks = 400
	}
	w := &World{
		opts:              opts,
		rng:               rand.New(rand.NewPCG(opts.Seed, opts.Seed^0x9e3779b97f4a7c15)),
		effectRNG:         rand.New(rand.NewPCG(opts.Seed^0x65666665637473, opts.Seed^0xe7037ed1a0b428db)),
		redoRNG:           rand.New(rand.NewPCG(opts.Seed^0x7265646f, opts.Seed^0xa0761d6478bd642f)),
		archiveRNG:        rand.New(rand.NewPCG(opts.Seed^0x61726368697665, opts.Seed^0x517cc1b727220a95)),
		clock:             clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
		faults:            opts.Faults,
		parentOf:          map[string]string{},
		observedRuns:      map[string]int{},
		observedEnvelopes: map[string]bool{},
		prunedEnvelopes:   map[string]bool{},
		invCache:          map[string]*simSessionCache{},
		verifiedDeleted:   map[string]bool{},
	}
	stores := wiring.Memory(w.clock)
	if opts.NewStores != nil {
		stores = opts.NewStores(w.clock)
	}
	w.stores = stores
	w.log, w.queue = stores.Log, stores.Queue
	w.index, w.deletions, w.janitorQueue = stores.Index, stores.Deletions, stores.JanitorQueue

	targets, err := target.NewRegistry(
		&target.Target{
			BusinessLine: simBusinessLine,
			ID:           simTargetID,
			Version:      "1",
			Default:      true,
			Decider:      target.DeciderEndpoint{URL: simDeciderURL, GuaranteeTier: orchestrator.TierL0Mediated, Timeout: 10 * time.Second},
			Capabilities: []string{"clock_now", "sim_echo", "device:*", "agent:" + simChildTargetID},
			Delegation:   target.DelegationBounds{MaxDepth: 2, MaxFanout: 2, BackgroundAfter: 30 * time.Second},
		},
		&target.Target{
			BusinessLine: simBusinessLine,
			ID:           simChildTargetID,
			Version:      "1",
			Decider:      target.DeciderEndpoint{URL: simDeciderURL, GuaranteeTier: orchestrator.TierL0Mediated, Timeout: 10 * time.Second},
			Capabilities: []string{"clock_now"},
		},
		&target.Target{
			BusinessLine: simEffectBusinessLine,
			ID:           simTargetID,
			Version:      "1",
			Default:      true,
			Decider:      target.DeciderEndpoint{URL: simDeciderURL, GuaranteeTier: orchestrator.TierL0Mediated, Timeout: 10 * time.Second},
		},
	)
	if err != nil {
		return nil, err
	}
	w.targets = targets
	w.decider = newSimDecider(w)

	keys, err := auth.NewKernelKeyring(w.clock, 0)
	if err != nil {
		return nil, err
	}
	if err := keys.GenerateKey(auth.PurposeStepToken, simBusinessLine, "sim-step"); err != nil {
		return nil, err
	}
	if err := keys.GenerateKey(auth.PurposeApprovalProof, simBusinessLine, "sim-proof"); err != nil {
		return nil, err
	}

	wrapped := stores
	wrapped.Outbox = simOutbox{Store: stores.Outbox, w: w}
	wrapped.Waking = flakyWaking{WakingLog: stores.Waking, w: w}
	wrapped.Index = barrierIndex{Index: stores.Index, w: w}
	wrapped.Dir = barrierDirectory{Directory: stores.Dir, w: w}

	simLocal := capability.Func{
		S: capability.Spec{Name: "sim_echo", Description: "deterministic echo", Idempotent: true, ReadOnly: true,
			Risk: v1.Risk_RISK_LOW, InputSchema: json.RawMessage(`{"type":"object"}`)},
		Fn: func(_ context.Context, inv capability.Invocation) ([]*v1.ContentBlock, error) {
			w.Stats.LocalCapabilities++
			return textBlocks("sim-ok:" + inv.CallID), nil
		},
	}

	var blobs artifact.BlobStore = artifact.NewMemBlobs()
	if opts.Archives {
		w.archiveBlobs = newSimArchiveBlobs(w)
		blobs = w.archiveBlobs
	}
	w.core = wiring.New(wrapped, wiring.Options{
		Clock:      w.clock,
		IDs:        ids.Sequential,
		Targets:    targets,
		HTTPClient: &http.Client{Transport: w.decider},
		Blobs:      blobs,
		Local:      []capability.Capability{capability.ClockNow(w.clock), simLocal},
		Security: wiring.SecurityOptions{
			NodeAuth:         simNodeAuth{},
			KernelKeys:       keys,
			SessionKeySecret: []byte("yanshi-sim-session-key-secret-v1"),
			ExternalPolicy:   simRelayPolicy{},
		},
		Limits: wiring.LimitOptions{
			LeaseTTL:       simLeaseTTL,
			DefaultTimeout: 15 * time.Second,
		},
		Observability: wiring.ObservabilityOptions{
			Tracer: opts.tracer,
		},
	})
	w.store = w.core.Store
	w.store.SnapshotEvery = 5
	if opts.Archives {
		w.store.ArchiveStageTTL = 5 * time.Second
	}
	w.svc = w.core.Service
	w.svc.SessionTx = w.wrapSessionTx(w.svc.SessionTx)
	w.hub = w.core.Hub
	w.artifacts = w.core.Artifacts
	if opts.Effects {
		if err := w.initEffects(); err != nil {
			return nil, err
		}
	}
	for i := range opts.Sessions {
		user := fmt.Sprintf("u%d", i)
		w.users = append(w.users, user)
		sid, err := w.svc.Create(context.Background(), service.CreateRequest{
			BusinessLine: simBusinessLine,
			EndUser:      user,
			TargetID:     simTargetID,
		})
		if err != nil {
			return nil, err
		}
		w.sessions = append(w.sessions, sid)
	}
	for i := range opts.Workers {
		w.workers = append(w.workers, w.newWorker(i))
	}
	w.janitors = append(w.janitors, w.newJanitor())
	return w, nil
}

func (w *World) newWorker(slot int) *runtime.Worker {
	w.nextW++
	prefix := "w"
	pool := workqueue.Pool{BusinessLines: []string{simBusinessLine}}
	if slot == 0 && w.opts.Workers > 1 {
		prefix = interactiveWkr
		pool = workqueue.Pool{BusinessLines: []string{simBusinessLine}, MinPriority: workqueue.Interactive}
	}
	cfg := w.core.WorkerConfig(fmt.Sprintf("%s%d", prefix, w.nextW), pool, nil)
	cfg.Store = &session.Store{
		Log:             flakyLog{Log: w.core.Store.Log, w: w},
		Waking:          w.core.Store.Waking,
		IDs:             w.core.Store.IDs,
		Clock:           w.clock,
		Snapshots:       w.core.Store.Snapshots,
		Deletions:       w.core.Store.Deletions,
		Outbox:          w.core.Store.Outbox,
		Interactions:    w.core.Store.Interactions,
		Archives:        w.core.Store.Archives,
		Blobs:           w.core.Store.Blobs,
		ArchiveStageTTL: w.core.Store.ArchiveStageTTL,
	}
	cfg.Queue = poolQueue{Queue: w.queue, w: w}
	cfg.LeaseTTL = simLeaseTTL
	cfg.MaxTakeovers = 6
	cfg.MaxDeciderErrors = 4
	return runtime.New(cfg)
}

func (w *World) known() []string {
	out := make([]string, 0, len(w.sessions)+len(w.closed)+len(w.children))
	out = append(out, w.sessions...)
	out = append(out, w.closed...)
	out = append(out, w.children...)
	return out
}

// completedDeletions 按 Session ID 排序去重，覆盖已被替换的会话和仍在已知列表中的子会话。
func (w *World) completedDeletions(ctx context.Context) ([]string, error) {
	ids := slices.Concat(w.known(), w.deleted, w.effectSim.sessions)
	slices.Sort(ids)
	var completed []string
	for _, sid := range slices.Compact(ids) {
		tomb, err := w.deletions.Get(ctx, sid)
		if errors.Is(err, lifecycle.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("get tombstone %s: %w", sid, err)
		}
		if !tomb.CompletedAt.IsZero() {
			completed = append(completed, sid)
		}
	}
	return completed, nil
}

// Fingerprint 返回全部持久状态与出站信封的确定性摘要，供确定性及 PG/分片差分校验使用。
func (w *World) Fingerprint() string {
	ctx := context.Background()
	var buf bytes.Buffer
	ids := slices.Clone(w.known())
	slices.Sort(ids)
	for _, sid := range ids {
		events, err := eventlog.ReadAll(ctx, w.store.History(), sid, 0)
		if err != nil {
			fmt.Fprintf(&buf, "err:%s:%v\n", sid, err)
			continue
		}
		fmt.Fprintf(&buf, "s:%s:%d\n", sid, len(events))
		for _, e := range events {
			wire, _ := proto.MarshalOptions{Deterministic: true}.Marshal(e)
			h := sha256.Sum256(wire)
			fmt.Fprintf(&buf, "%x\n", h)
		}
	}
	// 只比较删除完成集合。快照生成时机随存储实现而异，残留由不变量单独检查。
	completed, err := w.completedDeletions(ctx)
	if err != nil {
		fmt.Fprintf(&buf, "deletions error: %v\n", err)
	}
	for _, sid := range completed {
		fmt.Fprintf(&buf, "deleted:%s\n", sid)
	}
	if w.opts.Effects {
		buf.Write(w.effectSim.fingerprint.Bytes())
	}
	w.fingerprintOutbox(&buf)
	sum := sha256.Sum256(buf.Bytes())
	return hex.EncodeToString(sum[:])
}

func (w *World) CollectStats() {
	ctx := context.Background()
	for _, sid := range w.known() {
		events, err := eventlog.ReadAll(ctx, w.store.History(), sid, 0)
		if err != nil {
			continue
		}
		requested := 0
		for _, e := range events {
			switch p := e.GetPayload().(type) {
			case *v1.Event_InputAccepted:
				if !p.InputAccepted.GetSteered() {
					requested++
				}
				if p.InputAccepted.GetSchedule() != nil {
					w.Stats.SchedulesFired++
				}
			case *v1.Event_ProposalAccepted:
				w.Stats.ProposalsAccepted++
				if p.ProposalAccepted.GetControlKind() == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL {
					w.Stats.Failed++
				}
			case *v1.Event_ApprovalRequested:
				w.Stats.Approvals++
			case *v1.Event_EffectDispatched:
				if p.EffectDispatched.GetInteraction() != nil {
					w.Stats.Interactions++
				}
			case *v1.Event_EffectEvidenceRecorded:
				if p.EffectEvidenceRecorded.GetKind() == v1.EffectKind_EFFECT_KIND_INTERACTION {
					w.Stats.InteractionResponses++
				}
			case *v1.Event_ExecutionInterrupted:
				w.Stats.Interrupts++
			case *v1.Event_EffectCancelRequested:
				if p.EffectCancelRequested.GetKind() == v1.EffectKind_EFFECT_KIND_SCHEDULE {
					w.Stats.SchedulesCancelled++
				}
			}
		}
		if prev := w.observedRuns[sid]; requested > prev {
			w.Stats.Executions += requested - prev
			w.observedRuns[sid] = requested
		}
	}
}
