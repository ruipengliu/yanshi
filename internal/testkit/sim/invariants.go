package sim

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/delegation"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

type simSessionCache struct {
	syncedGen         uint64
	seq               uint64
	events            []*v1.Event
	state             session.State
	expectedEnvelopes map[string]outbox.Envelope
	endUser           string
	businessLine      string
	committedTokens   uint64
}

func newSimSessionCache() *simSessionCache {
	return &simSessionCache{expectedEnvelopes: map[string]outbox.Envelope{}}
}

func statesEqual(a, b *session.State) bool {
	sa, sb := a.Snapshot(), b.Snapshot()
	return sa != nil && sb != nil && proto.Equal(sa, sb)
}

func (w *World) syncSessionCache(ctx context.Context, sid string) (*simSessionCache, error) {
	if w.invCache == nil {
		w.invCache = map[string]*simSessionCache{}
	}
	c := w.invCache[sid]
	if c != nil && w.invSyncing && c.syncedGen == w.invGen {
		return c, nil
	}
	if c == nil {
		c = newSimSessionCache()
		w.invCache[sid] = c
	}
	delta, err := eventlog.ReadAll(ctx, w.store.History(), sid, c.seq)
	if err != nil {
		return nil, err
	}
	c.syncedGen = w.invGen
	if len(delta) == 0 {
		if c.seq > 0 {
			if tomb, err := w.deletions.Get(ctx, sid); err == nil && !tomb.CompletedAt.IsZero() {
				c = newSimSessionCache()
				c.syncedGen = w.invGen
				w.invCache[sid] = c
			} else if err != nil && !errors.Is(err, lifecycle.ErrNotFound) {
				return nil, err
			}
		}
		return c, nil
	}
	for _, e := range delta {
		wantSeq := c.seq + 1
		if e.GetSeq() != wantSeq {
			return nil, fmt.Errorf("invariant: session %s seq gap at index %d (got %d)", sid, wantSeq-1, e.GetSeq())
		}
		if d := e.GetEffectDispatched(); d != nil && d.GetAdapterId() == effect.ChildExecutionAdapterID {
			if child, err := delegation.ChildSessionID(sid, d.GetEffectId(), c.state.Created.GetEndUser()); err == nil && child != "" {
				if !slices.Contains(w.children, child) {
					w.children = append(w.children, child)
				}
				if _, ok := w.parentOf[child]; !ok {
					w.parentOf[child] = sid
					w.Stats.Delegations++
				}
			}
		}
		for _, env := range session.SelectEnvelopes(&c.state, e) {
			c.expectedEnvelopes[env.EnvelopeID] = env
		}
		if err := c.state.Apply(e); err != nil {
			return nil, fmt.Errorf("invariant: session %s invalid log: %w", sid, err)
		}
		c.events = append(c.events, e)
		c.seq = e.GetSeq()
	}
	c.endUser = c.state.Created.GetEndUser()
	c.businessLine = c.state.Created.GetBusinessLine()
	return c, nil
}

// 直接读底层存储，避免墓碑遮蔽尚未清除的数据。
func checkDeletedData(ctx context.Context, log eventlog.Log, snapshots session.Snapshots, sid string) error {
	if events, err := log.Read(ctx, sid, 0, 1); err != nil {
		return err
	} else if len(events) != 0 {
		return fmt.Errorf("invariant: deleted session %s retains events", sid)
	}
	if snapshots != nil {
		if snap, err := snapshots.Get(ctx, sid); err != nil {
			return err
		} else if snap != nil {
			return fmt.Errorf("invariant: deleted session %s retains snapshot", sid)
		}
	}
	return nil
}

// CheckInvariants 验证事件日志投影、快照等价、唯一活跃 Execution、出站信封、用量与删除不变量。
func (w *World) CheckInvariants() error {
	ctx := context.Background()
	w.CollectStats()
	w.invCache = map[string]*simSessionCache{}
	w.invGen++
	w.invSyncing = true
	defer func() { w.invSyncing = false }()

	completed, err := w.completedDeletions(ctx)
	if err != nil {
		return err
	}
	for _, sid := range completed {
		if err := checkDeletedData(ctx, w.log, w.stores.Snapshots, sid); err != nil {
			return err
		}
	}
	liveBlobs := map[string]bool{}
	for _, sid := range w.known() {
		if _, deleted := slices.BinarySearch(completed, sid); deleted {
			continue
		}
		c, err := w.syncSessionCache(ctx, sid)
		if err != nil {
			return err
		}
		if len(c.events) == 0 {
			continue
		}
		if w.opts.Archives && w.store.Archives != nil && w.archiveBlobs != nil {
			if manifest, has, err := w.store.Archives.GetManifest(ctx, sid); err != nil {
				return fmt.Errorf("invariant(SealedArchive): get manifest %s: %w", sid, err)
			} else if has {
				if manifest.ArchivedThroughSeq == 0 || manifest.ArchivedThroughSeq > c.seq {
					return fmt.Errorf("invariant(SealedArchive): session %s archivedThrough=%d out of [1..%d]", sid, manifest.ArchivedThroughSeq, c.seq)
				}
				if len(manifest.Segments) == 0 {
					return fmt.Errorf("invariant(SealedArchive): session %s manifest has empty segments", sid)
				}
				var covered uint64
				for _, seg := range manifest.Segments {
					if seg.FromSeq != covered+1 || seg.ToSeq < seg.FromSeq || seg.BlobKey == "" {
						return fmt.Errorf("invariant(SealedArchive): session %s non-contiguous segment [%d..%d] after %d", sid, seg.FromSeq, seg.ToSeq, covered)
					}
					if !w.archiveBlobs.hasKey(seg.BlobKey) {
						return fmt.Errorf("invariant(SealedArchive): session %s missing archive blob %s", sid, seg.BlobKey)
					}
					liveBlobs[seg.BlobKey] = true
					covered = seg.ToSeq
				}
				if covered != manifest.ArchivedThroughSeq {
					return fmt.Errorf("invariant(SealedArchive): session %s segments cover %d != archivedThrough %d", sid, covered, manifest.ArchivedThroughSeq)
				}
				readAfter := uint64(0)
				if manifest.ArchivedThroughSeq > 0 {
					readAfter = manifest.ArchivedThroughSeq - 1
				}
				hotFirst, err := w.log.Read(ctx, sid, readAfter, 1)
				if err != nil {
					return fmt.Errorf("invariant(SealedArchive): hot Read %s: %w", sid, err)
				}
				if len(hotFirst) == 0 || hotFirst[0].GetSeq() != manifest.ArchivedThroughSeq {
					gotSeq := uint64(0)
					if len(hotFirst) > 0 {
						gotSeq = hotFirst[0].GetSeq()
					}
					return fmt.Errorf("invariant(SealedArchive): session %s hot anchor seq=%d want %d", sid, gotSeq, manifest.ArchivedThroughSeq)
				}
			}
		}
		loaded, err := w.store.Load(ctx, sid)
		if err != nil {
			return err
		}
		if !statesEqual(loaded, &c.state) {
			return fmt.Errorf("invariant: session %s snapshot diverges from Reduce at seq %d (version %d)", sid, c.seq, session.ProjectionVersion)
		}
		active := 0
		// 用全量遍历独立核对回放与快照各自派生的工作索引。
		var pending, failed string
		for _, ex := range c.state.Executions.All {
			if ex.Active {
				active++
			}
			if c.state.Closed == nil && ex.Status == session.ExecutionDone {
				if len(ex.PendingEffectIDs(&c.state)) != 0 {
					if pending == "" || ex.ExecID < pending {
						pending = ex.ExecID
					}
				} else if len(ex.UnhandledFailedEffects(&c.state)) != 0 && (failed == "" || ex.ExecID < failed) {
					failed = ex.ExecID
				}
			}
		}
		for _, st := range []*session.State{loaded, &c.state} {
			p, f := st.DoneWork()
			if p != st.Executions.Get(pending) || f != st.Executions.Get(failed) {
				return fmt.Errorf("invariant: post-done work index diverges at seq %d", c.seq)
			}
		}
		if active > 1 {
			return fmt.Errorf("invariant: session %s has %d active executions", sid, active)
		}
		if c.state.Closed != nil && active > 0 {
			return fmt.Errorf("invariant: closed session %s retains active execution", sid)
		}
		if err := checkExecutionBarrierInvariants(sid, c.events); err != nil {
			return err
		}
	}
	if err := w.checkArchiveInvariants(ctx, completed, liveBlobs); err != nil {
		return err
	}
	if err := w.checkOutbox(); err != nil {
		return err
	}
	if err := w.checkEndUserDeleted(true); err != nil {
		return err
	}
	return w.checkDeleted(true)
}

// checkExecutionBarrierInvariants 对照 docs/specs/ExecutionBarrier.tla 核验模拟轨迹：
// FencedEpochCommit（exec_epoch 严格单调与 state_rev 连续递增）、
// BarrierSafety（终态提交消费水位完整）、IdempotentProposalReplay（proposal_id 唯一提交）。
func checkExecutionBarrierInvariants(sid string, events []*v1.Event) error {
	type execTrack struct {
		epoch       uint64
		stateRev    uint64
		consumedSeq uint64
		terminated  bool
	}
	execs := make(map[string]*execTrack)
	seenProposals := make(map[string]uint64)
	for _, e := range events {
		switch p := e.GetPayload().(type) {
		case *v1.Event_ExecutionStarted:
			m := p.ExecutionStarted
			tr := execs[m.GetExecId()]
			if tr == nil {
				tr = &execTrack{}
				execs[m.GetExecId()] = tr
			}
			if tr.terminated {
				return fmt.Errorf("invariant(ExecutionBarrier): session %s exec %s started after termination at seq %d", sid, m.GetExecId(), e.GetSeq())
			}
			if m.GetExecEpoch() <= tr.epoch {
				return fmt.Errorf("invariant(ExecutionBarrier): session %s exec %s non-monotonic epoch %d <= %d at seq %d", sid, m.GetExecId(), m.GetExecEpoch(), tr.epoch, e.GetSeq())
			}
			tr.epoch = m.GetExecEpoch()
		case *v1.Event_ExecutionInterrupted:
			if tr := execs[p.ExecutionInterrupted.GetExecId()]; tr != nil {
				tr.terminated = true
			}
		case *v1.Event_ProposalAccepted:
			m := p.ProposalAccepted
			tr := execs[m.GetExecId()]
			if tr == nil {
				return fmt.Errorf("invariant(ExecutionBarrier): session %s proposal for unknown exec %s at seq %d", sid, m.GetExecId(), e.GetSeq())
			}
			if tr.terminated {
				return fmt.Errorf("invariant(ExecutionBarrier): session %s exec %s proposal after termination at seq %d", sid, m.GetExecId(), e.GetSeq())
			}
			if m.GetExecEpoch() != tr.epoch {
				return fmt.Errorf("invariant(ExecutionBarrier): session %s exec %s fenced epoch commit got %d want %d at seq %d", sid, m.GetExecId(), m.GetExecEpoch(), tr.epoch, e.GetSeq())
			}
			if m.GetStateRev() != tr.stateRev+1 {
				return fmt.Errorf("invariant(ExecutionBarrier): session %s exec %s non-contiguous state_rev got %d want %d at seq %d", sid, m.GetExecId(), m.GetStateRev(), tr.stateRev+1, e.GetSeq())
			}
			if m.GetConsumedSeq() < tr.consumedSeq || m.GetConsumedSeq() >= e.GetSeq() {
				return fmt.Errorf("invariant(ExecutionBarrier): session %s exec %s invalid consumed_seq %d (prev=%d, commit=%d)", sid, m.GetExecId(), m.GetConsumedSeq(), tr.consumedSeq, e.GetSeq())
			}
			if prevSeq, dup := seenProposals[m.GetProposalId()]; dup {
				return fmt.Errorf("invariant(ExecutionBarrier): session %s duplicate proposal_id %s committed at seq %d and %d", sid, m.GetProposalId(), prevSeq, e.GetSeq())
			}
			seenProposals[m.GetProposalId()] = e.GetSeq()
			tr.stateRev = m.GetStateRev()
			tr.consumedSeq = m.GetConsumedSeq()
			if m.GetControlKind() == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE ||
				m.GetControlKind() == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL {
				// 仅外部 Decider 提交的正式提案（含 ProposalSha256）经 CommitBarrier 约束消费至 commitSeq-1；
				// 内核合成失败事件（如 barrier_exhausted / target_error）诚实保留已消费水位。
				if m.GetProposalSha256() != "" && m.GetConsumedSeq() != e.GetSeq()-1 {
					return fmt.Errorf("invariant(ExecutionBarrier): session %s exec %s terminal commit skipped unconsumed facts (consumed=%d commit=%d)", sid, m.GetExecId(), m.GetConsumedSeq(), e.GetSeq())
				}
				tr.terminated = true
			}
		}
	}
	return nil
}
