package runtime

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type countingRevocations struct {
	checks  atomic.Int32
	revoked atomic.Bool
}

func (r *countingRevocations) CheckAuthoritative(context.Context, string, string, []summary.SourceVersion) (bool, string, error) {
	r.checks.Add(1)
	if r.revoked.Load() {
		return true, "revoked", nil
	}
	return false, "", nil
}

func restrictedStream(t *testing.T) (*clock.Fake, *memqueue.Queue, *session.Store, *session.State, policy.TaintContext) {
	t.Helper()
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	q := memqueue.New(clk)
	store := &session.Store{Log: memlog.New(), IDs: ids.Sequential("id"), Clock: clk}
	st := &session.State{SessionID: "ses_v1_000_000_s1"}
	// 使用可边流式输出但仍属受限（Restricted=true）的来源标签，触发非缓冲权威检查路径。
	taint := policy.TaintContext{
		Provenance: v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED,
		Labels:     []string{policy.UntrustedExternal},
		Sources:    []policy.SourceRef{{Kind: "doc", ID: "d1", BusinessLine: "bl", Epoch: 1}},
	}
	if err := store.Commit(ctx, st, sessionCreated(), &v2.Event{
		Envelope: session.TaintEnvelope(st, taint),
		Payload:  &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec1", InputId: "in1"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, st.SessionID, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}

	return clk, q, store, st, taint
}

func TestStreamDisclosureWatchCachesWithinLeaseAndAbortsOnPush(t *testing.T) {
	ctx := t.Context()
	clk, q, store, st, taint := restrictedStream(t)
	revs := &countingRevocations{}
	changed := make(chan struct{}, 1)
	eval := &policy.Evaluator{
		Revocations: revs,
		Clock:       clk,
		WatchAuthority: func(_ context.Context, _, _ string) policy.AuthorityWatch {
			return policy.AuthorityWatch{
				Poll: func() bool {
					select {
					case <-changed:
						return true
					default:
						return false
					}
				},
				Stop:    func() {},
				Trusted: true,
			}
		},
	}

	var sentChunks int
	loop := streamingFakeLoop{fn: func(callCtx context.Context, req *v2.DecideRequest, onDelta func(decider.DraftDelta)) (*v2.Proposal, error) {
		for i := range 200 {
			if callCtx.Err() != nil {
				return nil, callCtx.Err()
			}
			onDelta(decider.DraftDelta{Text: "x"})
			sentChunks = i + 1
		}
		return &v2.Proposal{
			ProposalId: "p1", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
			ConsumedSeq: req.GetFactsThrough(),
			Control:     &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}, nil
	}}
	execSvc := fakeExecService{
		submit: func(ctx context.Context, sid string, p *v2.Proposal) (*v2.SubmitProposalResponse, error) {
			cur, err := store.Load(ctx, sid)
			if err != nil {
				return nil, err
			}
			exec := cur.Executions.Get(p.GetExecId())
			err = store.Commit(ctx, cur, &v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
				ExecId: p.GetExecId(), ExecEpoch: p.GetExecEpoch(), ProposalId: p.GetProposalId(),
				StateRev: exec.StateRev + 1, ConsumedSeq: cur.Seq,
				ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
			}}})
			return &v2.SubmitProposalResponse{Status: v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED}, err
		},
	}
	bus := live.NewMemBus()
	deltas, stop := bus.Subscribe(st.SessionID)
	defer stop()
	w := New(Config{
		ID: "worker", Store: store, Queue: q, Targets: testTargetRegistry(t),
		ExecutionLoops: fakeLoops{loop: loop}, ExecutionService: execSvc, Live: bus, Policy: eval,
		AcceptRelay: func(context.Context, string, string) (bool, error) { return true, nil },
	})
	if _, err := w.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if got := revs.checks.Load(); got != 2 {
		t.Fatalf("authority revocation checks during 200-chunk stream = %d, want 2", got)
	}
	if sentChunks != 200 {
		t.Fatalf("sentChunks = %d, want 200", sentChunks)
	}

	// 验证推送失效能在流中途立即熔断，且不发出第 6 块内容。
	st, err := store.Load(ctx, st.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Commit(ctx, st, &v2.Event{
		Envelope: session.TaintEnvelope(st, taint),
		Payload:  &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec2", InputId: "in2"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, st.SessionID, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	for len(deltas) > 0 {
		<-deltas
	}
	var publishedAfterRevoke atomic.Bool
	var dataChunks int
	abortLoop := streamingFakeLoop{fn: func(callCtx context.Context, _ *v2.DecideRequest, onDelta func(decider.DraftDelta)) (*v2.Proposal, error) {
		for i := range 20 {
			if callCtx.Err() != nil {
				return nil, callCtx.Err()
			}
			if i == 5 {
				for len(deltas) > 0 {
					if d := <-deltas; d.CancelID == "" && !d.End {
						dataChunks++
					}
				}
				revs.revoked.Store(true)
				changed <- struct{}{}
			}
			onDelta(decider.DraftDelta{Text: "ok"})
			if i >= 5 && callCtx.Err() == nil {
				publishedAfterRevoke.Store(true)
			}
		}
		return nil, errors.New("stream should have aborted")
	}}
	w.cfg.ExecutionLoops = fakeLoops{loop: abortLoop}
	// 新执行必须重新排队，再取得自己的代次。下面仍验证第六块之前收到撤回。
	mustStep(t, w)
	if w.lease != nil {
		t.Fatal("expected previous lease to be released")
	}
	if _, err := w.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if publishedAfterRevoke.Load() {
		t.Fatal("stream continued past revocation signal")
	}
	var sawCancel bool
	var trailingData int
	for len(deltas) > 0 {
		d := <-deltas
		if d.CancelID != "" && d.CancelReason == "disclosure" {
			sawCancel = true
			continue
		}
		if !d.End {
			trailingData++
		}
	}
	if !sawCancel {
		t.Fatal("expected disclosure cancel frame")
	}
	if dataChunks != 5 || trailingData != 0 {
		t.Fatalf("published dataChunks = %d (trailing = %d), want 5 (trailing = 0)", dataChunks, trailingData)
	}
	st, err = store.Load(ctx, st.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if st.Executions.Get("exec2").FailureCode != "disclosure_denied" {
		t.Fatalf("failure code = %q, want disclosure_denied", st.Executions.Get("exec2").FailureCode)
	}
}

type streamRevocations func() (bool, string, error)

func (f streamRevocations) CheckAuthoritative(context.Context, string, string, []summary.SourceVersion) (bool, string, error) {
	return f()
}

type observedStream struct {
	live.Discard
	data, cancels atomic.Int32
}

func (b *observedStream) Publish(d live.Delta) {
	if d.Text != "" || d.Reasoning != "" {
		b.data.Add(1)
	}
	if d.CancelReason == "disclosure" {
		b.cancels.Add(1)
	}
}

// 在总线入口计数，避免队列收到取消后清空数据，掩盖先前已经发布的那一帧。
func TestStreamAuthorityAtPublish(t *testing.T) {
	for _, mode := range []string{"during_check", "slow_check", "nil_poll", "disconnected", "lease_expired", "unavailable"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			clk, q, store, st, _ := restrictedStream(t)
			bus := &observedStream{}
			var streaming, revoked, dirty bool
			checks, stopped := 0, 0
			evaluator := &policy.Evaluator{
				Clock: clk,
				Revocations: streamRevocations(func() (bool, string, error) {
					if !streaming {
						return false, "", nil
					}
					checks++
					if mode == "unavailable" {
						return false, "", shard.ErrUnavailable
					}
					before := revoked
					if checks == 1 {
						switch mode {
						case "during_check":
							revoked, dirty = true, true
						case "slow_check":
							revoked = true
							clk.Advance(2 * time.Second)
						}
					}
					return before, "revoked", nil
				}),
				WatchAuthority: func(context.Context, string, string) policy.AuthorityWatch {
					w := policy.AuthorityWatch{Trusted: true, Stop: func() { stopped++ }}
					if mode != "nil_poll" {
						w.Poll = func() bool {
							if mode == "disconnected" {
								return true
							}
							report := dirty
							dirty = false
							return report
						}
					}
					return w
				},
			}
			loop := streamingFakeLoop{fn: func(ctx context.Context, _ *v2.DecideRequest, emit func(decider.DraftDelta)) (*v2.Proposal, error) {
				streaming = true
				emit(decider.DraftDelta{Text: "first"})
				if ctx.Err() == nil {
					revoked = true
					if mode == "lease_expired" {
						clk.Advance(2 * time.Second)
					}
					emit(decider.DraftDelta{Reasoning: "second"})
				}
				return nil, ctx.Err()
			}}
			w := New(Config{ID: "w", Store: store, Queue: q, Policy: evaluator, Targets: testTargetRegistry(t), Live: bus,
				ExecutionLoops: fakeLoops{loop: loop}, ExecutionService: fakeExecService{}, MaxModelErrors: 1, AcceptRelay: func(context.Context, string, string) (bool, error) { return true, nil }})
			mustStep(t, w)
			_, err := w.Step(ctx)
			want := int32(1)
			if mode == "unavailable" || mode == "during_check" || mode == "slow_check" {
				want = 0
			}
			if bus.data.Load() != want || bus.cancels.Load() != 1 || stopped != 1 {
				t.Errorf("data=%d want=%d cancels=%d stops=%d checks=%d", bus.data.Load(), want, bus.cancels.Load(), stopped, checks)
			}
			after, loadErr := store.Load(ctx, st.SessionID)
			if loadErr != nil {
				t.Fatal(loadErr)
			}
			exec := after.Executions.Get("exec1")
			if mode == "unavailable" {
				if !errors.Is(err, shard.ErrUnavailable) || !exec.Active || exec.FailureCode != "" {
					t.Errorf("authority failure consumed execution: %v failure=%q", err, exec.FailureCode)
				}
			} else if err != nil || exec.FailureCode != "disclosure_denied" {
				t.Errorf("failure=%q err=%v", exec.FailureCode, err)
			}
		})
	}
}

type streamRisk func(policy.DisclosureRequest) policy.DisclosureDecision

func (f streamRisk) TightenDisclosure(_ context.Context, r policy.DisclosureRequest, _ policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	return f(r), nil
}

// 无显式输入 ID 和标签的普通消息也必须服从对回复目的端单独设置的风控与注销屏障。
func TestStreamFirstFrameWithPlainInput(t *testing.T) {
	for _, mode := range []string{"deny", "erase", "unavailable"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(100, 0))
			q := memqueue.New(clk)
			store := &session.Store{Log: memlog.New(), Deletions: lifecycle.NewMemDeletions(), Clock: clk, IDs: ids.Sequential("id")}
			st := &session.State{SessionID: "ses_v1_000_000_stream"}
			if err := store.Commit(ctx, st, sessionCreated(), &v2.Event{Payload: &v2.Event_InputAccepted{
				InputAccepted: &v2.InputAccepted{ExecId: "exec", Input: model.TextBlocks("plain")},
			}}); err != nil {
				t.Fatal(err)
			}
			if err := q.Enqueue(ctx, st.SessionID, workqueue.Class{}); err != nil {
				t.Fatal(err)
			}
			bus := &observedStream{}
			var offline atomic.Bool
			store.Deletions = offlineStreamOwner{store.Deletions, &offline}
			var checked int
			gate := streamRisk(func(r policy.DisclosureRequest) policy.DisclosureDecision {
				if r.Exit == policy.ExitReplyArtifact {
					checked++
					switch mode {
					case "deny":
						return policy.DisclosureDecision{Decision: policy.Deny}
					case "erase":
						if _, err := store.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "bl", EndUser: "u", RequestID: "erase", RequestedAt: clk.Now()}); err != nil {
							t.Fatal(err)
						}
					case "unavailable":
						offline.Store(true)
					}
				}
				return policy.DisclosureDecision{Decision: policy.Allow}
			})
			loop := streamingFakeLoop{fn: func(call context.Context, _ *v2.DecideRequest, emit func(decider.DraftDelta)) (*v2.Proposal, error) {
				emit(decider.DraftDelta{Text: "private"})
				return nil, call.Err()
			}}
			w := New(Config{ID: "w", Store: store, Queue: q, Targets: testTargetRegistry(t), Live: bus, Policy: &policy.Evaluator{Clock: clk, Hooks: []policy.RiskHook{gate}}, ExecutionLoops: fakeLoops{loop: loop}, ExecutionService: fakeExecService{}, MaxModelErrors: 1})
			mustStep(t, w)
			_, err := w.Step(ctx)
			if checked != 1 || bus.data.Load() != 0 || bus.cancels.Load() != 1 {
				t.Fatalf("checks=%d published=%d cancelled=%d err=%v", checked, bus.data.Load(), bus.cancels.Load(), err)
			}
			if mode == "unavailable" && !errors.Is(err, shard.ErrUnavailable) || mode != "unavailable" && err != nil {
				t.Fatal(err)
			}
		})
	}
}

type offlineStreamOwner struct {
	lifecycle.Deletions
	offline *atomic.Bool
}

func (d offlineStreamOwner) GetEndUser(ctx context.Context, bl, user string) (*lifecycle.EndUserTombstone, error) {
	if d.offline.Load() {
		return nil, shard.ErrUnavailable
	}
	return d.Deletions.GetEndUser(ctx, bl, user)
}
