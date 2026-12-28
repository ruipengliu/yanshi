// Package live 是 Session 级的实时增量扇出（模型 token 流等）。
// 增量是易失的：不进入 Event 日志，丢失后由随后提交的完整事件覆盖。
package live

import (
	"container/list"
	"context"
	"hash/maphash"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
)

type Delta struct {
	SessionID string `json:"session_id"`
	ExecID    string `json:"exec_id"`
	ExecEpoch uint64 `json:"exec_epoch"`
	// AfterSeq 是生成所依据的日志位置，也供旧端匹配草稿。
	AfterSeq     uint64 `json:"after_seq,omitempty"`
	StreamID     string `json:"stream_id,omitempty"`
	Generation   uint64 `json:"generation,omitempty"`
	ChunkSeq     uint64 `json:"chunk_seq,omitempty"`
	CancelID     string `json:"cancel_id,omitempty"`
	CancelReason string `json:"reason,omitempty"`
	// CancelStarted 只在进程间传递，用于统计写口的封代延迟。
	CancelStarted *time.Time `json:"cancel_started,omitempty"`
	// Source 只用于进程内封住换源时已排队的增量。
	Source string `json:"-"`
	// Disconnected 通知远端订阅者控制队列已无法继续投递。
	Disconnected bool   `json:"disconnected,omitempty"`
	Text         string `json:"text,omitempty"`
	// Reasoning 是思考过程的增量，与 Text 分开累积与补发。
	Reasoning string `json:"reasoning,omitempty"`
	// Snapshot 为 true 时 Text 与 Reasoning 是这条消息到目前为止的全文，由 Subscribe 补发给晚加入的订阅者。
	Snapshot bool `json:"snapshot,omitempty"`
	// End 表示这次生成结束（提交或失败），之后不再有它的增量。
	End bool `json:"end,omitempty"`
}

// StreamKey returns StreamID, falling back to ExecID when unset.
func (d Delta) StreamKey() string {
	if d.StreamID != "" {
		return d.StreamID
	}
	return d.ExecID
}

func (d Delta) Cancellation() *v2.StreamCancelled {
	if d.CancelID == "" {
		return nil
	}
	return &v2.StreamCancelled{StreamId: d.StreamKey(), Generation: d.Generation, CancelId: d.CancelID, Reason: d.CancelReason}
}

// CancelTarget 只保留重建取消帧所需的定位信息，不引用正文、推理内容或已有的取消原因。
type CancelTarget struct {
	SessionID, ExecID, StreamID     string
	ExecEpoch, AfterSeq, Generation uint64
	Source                          string
	Disconnected                    bool
}

func (d Delta) CancelTarget() CancelTarget {
	return CancelTarget{
		SessionID: d.SessionID, ExecID: d.ExecID, StreamID: d.StreamID,
		ExecEpoch: d.ExecEpoch, AfterSeq: d.AfterSeq, Generation: d.Generation,
		Source: d.Source, Disconnected: d.Disconnected,
	}
}

func (c CancelTarget) Cancel(reason string) Delta {
	d := Delta{
		SessionID: c.SessionID, ExecID: c.ExecID, StreamID: c.StreamID,
		ExecEpoch: c.ExecEpoch, AfterSeq: c.AfterSeq, Generation: c.Generation,
		Source: c.Source, Disconnected: c.Disconnected,
	}
	d.CancelID = d.StreamKey() + "/" + strconv.FormatUint(d.Generation, 10)
	d.CancelReason = reason
	started := time.Now()
	d.CancelStarted = &started
	return d
}

func (d Delta) Cancel(reason string) Delta {
	return d.CancelTarget().Cancel(reason)
}

func (d Delta) Proto() *v2.LiveDelta {
	return &v2.LiveDelta{SessionId: d.SessionID, ExecId: d.ExecID, ExecEpoch: d.ExecEpoch, AfterSeq: d.AfterSeq,
		Text: d.Text, Reasoning: d.Reasoning, Snapshot: d.Snapshot, End: d.End, StreamId: d.StreamID, Generation: d.Generation, ChunkSeq: d.ChunkSeq}
}

// Gate 是单个流的发送水位。调用方持有对应的锁或独占写口。
type Gate struct {
	generation, chunk, cancelled uint64
	ended                        bool
	cancelledIDs                 []uint64
}

func (g *Gate) Accept(d Delta) bool {
	if d.CancelID != "" {
		if d.Generation == 0 {
			return false
		}
		if slices.Contains(g.cancelledIDs, d.Generation) {
			return false
		}
		const recentCancels = 64
		if len(g.cancelledIDs) == recentCancels {
			copy(g.cancelledIDs, g.cancelledIDs[1:])
			g.cancelledIDs = g.cancelledIDs[:recentCancels-1]
		}
		g.cancelledIDs = append(g.cancelledIDs, d.Generation)
		g.cancelled = max(g.cancelled, d.Generation)
		return true
	}
	if d.Generation == 0 {
		return g.generation == 0 && g.cancelled == 0
	}
	if d.Generation <= g.cancelled || d.Generation < g.generation {
		return false
	}
	if d.Generation > g.generation {
		g.generation, g.chunk, g.ended = d.Generation, 0, false
	}
	if g.ended {
		return false
	}
	if d.End {
		g.ended = true
		return true
	}
	if d.ChunkSeq <= g.chunk {
		return false
	}
	g.chunk = d.ChunkSeq
	return true
}

// maxDraft 限制晚加入者的补发长度与单帧增量上限。
const maxDraft = 256 << 10

func clampPairUTF8(text, reasoning string, limit int) (string, string) {
	if limit <= 0 {
		return "", ""
	}
	if len(reasoning) > limit {
		reasoning = trimUTF8(reasoning, limit)
		return "", reasoning
	}
	remain := limit - len(reasoning)
	if len(text) > remain {
		text = trimUTF8(text, remain)
	}
	return text, reasoning
}

func trimUTF8(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return s[:limit]
}

type draft struct {
	head            Delta
	text, reasoning strings.Builder
	overflow        bool
}

func (d *draft) same(x Delta) bool {
	return d.head.Generation == x.Generation && d.head.ExecEpoch == x.ExecEpoch && d.head.AfterSeq == x.AfterSeq
}

type Bus interface {
	Publish(d Delta)
	// Subscribe 返回该 Session 的增量通道。控制消息塞不进队列时，通道关闭。
	Subscribe(sessionID string) (<-chan Delta, func())
}

type stream struct {
	gate  Gate
	draft *draft
}

type memSession struct {
	subs    map[*Queue]struct{}
	streams map[string]*stream
}

const shardCount = 64

// MemBus 按 Session 分片。草稿、扇出和订阅快照共用分片锁，快照与后续增量不会重叠。
type MemBus struct {
	seed   maphash.Seed
	shards [shardCount]busShard
}

func (b *MemBus) shard(id string) *busShard {
	return &b.shards[maphash.String(b.seed, id)%shardCount]
}

type busShard struct {
	mu              sync.Mutex
	sessions        map[string]*memSession
	retired         map[retirementKey]*list.Element
	retirementOrder list.List

	ctx       context.Context
	deletions lifecycle.Deletions
	watches   map[string]*deletionWatch
}

func NewMemBus() *MemBus {
	return NewMemBusWithDeletions(context.Background(), nil)
}

// NewMemBusWithDeletions 让每个进程清掉自己的易失缓存，独立于 Janitor 所在的进程。
func NewMemBusWithDeletions(ctx context.Context, d lifecycle.Deletions) *MemBus {
	b := &MemBus{seed: maphash.MakeSeed()}
	for i := range b.shards {
		sh := &b.shards[i]
		sh.sessions = make(map[string]*memSession)
		sh.retired = make(map[retirementKey]*list.Element)
		if d != nil {
			sh.watches = make(map[string]*deletionWatch)
		}
		sh.ctx, sh.deletions = ctx, d
	}
	return b
}

func (b *busShard) session(id string) *memSession {
	s := b.sessions[id]
	if s == nil {
		s = &memSession{subs: map[*Queue]struct{}{}, streams: map[string]*stream{}}
		b.sessions[id] = s
		b.retainWatch(id)
	}
	return s
}

func (b *MemBus) Publish(d Delta) {
	b.shard(d.SessionID).publish(d)
}

func (b *busShard) publish(d Delta) {
	if !b.lockSession(d.SessionID) {
		return
	}
	defer b.mu.Unlock()
	key := retirementKey{sessionID: d.SessionID, streamID: d.StreamKey()}
	s := b.sessions[d.SessionID]
	var f *stream
	if s != nil {
		f = s.streams[key.streamID]
	}
	if f == nil {
		f = &stream{}
		retired := b.retired[key]
		if retired != nil {
			f.gate = retired.Value.(retirement).gate
		}
		if !f.gate.Accept(d) {
			return
		}
		s = b.session(d.SessionID)
		if retired != nil {
			b.removeRetired(retired)
		}
		s.streams[key.streamID] = f
	} else if !f.gate.Accept(d) {
		return
	}
	if f.draft != nil && f.draft.head.Generation < f.gate.generation {
		f.draft = nil
	}

	switch {
	case d.CancelID != "":
		if f.draft != nil && f.draft.head.Generation <= d.Generation {
			f.draft = nil
		}
	case d.End:
		if f.draft != nil && (f.draft.same(d) || d.Generation != 0 && f.draft.head.Generation == d.Generation) {
			f.draft = nil
		}
	case !d.Snapshot:
		if len(d.Text)+len(d.Reasoning) > maxDraft {
			d.Text, d.Reasoning = clampPairUTF8(d.Text, d.Reasoning, maxDraft)
		}
		if f.draft == nil || !f.draft.same(d) {
			f.draft = &draft{head: d}
			f.draft.head.Text, f.draft.head.Reasoning = "", ""
		}
		cur := f.draft
		cur.head.ChunkSeq = d.ChunkSeq
		if cur.text.Len()+cur.reasoning.Len()+len(d.Text)+len(d.Reasoning) > maxDraft {
			cur.overflow = true
		} else if !cur.overflow {
			cur.text.WriteString(d.Text)
			cur.reasoning.WriteString(d.Reasoning)
		}
	}
	for q := range s.subs {
		if !q.Offer(d) {
			delete(s.subs, q)
		}
	}
	if f.draft == nil {
		b.retire(retirement{key: key, gate: f.gate})
		delete(s.streams, key.streamID)
	}
	b.removeEmpty(d.SessionID, s)
}

// SubscribeQueue 将已有队列直接挂到本进程 Session 扇出上；调用方负责在取消订阅后关闭 q（会话被删除或控制消息溢出时 MemBus 会提前关闭 q）。
func (b *MemBus) SubscribeQueue(sessionID string, q *Queue) func() {
	return b.shard(sessionID).subscribeQueue(sessionID, q)
}

func (b *busShard) subscribeQueue(sessionID string, q *Queue) func() {
	if !b.lockSession(sessionID) {
		q.Close()
		return func() {}
	}
	s := b.session(sessionID)
	s.subs[q] = struct{}{}
	for _, f := range s.streams {
		if d := f.draft; d != nil && !d.overflow && d.head.Generation == f.gate.generation && !f.gate.ended && d.text.Len()+d.reasoning.Len() > 0 {
			snapshot := d.head
			snapshot.Text, snapshot.Reasoning, snapshot.Snapshot = d.text.String(), d.reasoning.String(), true
			q.Offer(snapshot)
		}
	}
	b.mu.Unlock()
	return func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		delete(s.subs, q)
		b.removeEmpty(sessionID, s)
	}
}

func (b *MemBus) Subscribe(sessionID string) (<-chan Delta, func()) {
	q := NewQueue()
	unsubscribe := b.SubscribeQueue(sessionID, q)
	return q.Deltas(), func() {
		unsubscribe()
		q.Close()
	}
}

func (b *busShard) removeEmpty(id string, s *memSession) {
	if b.sessions[id] == s && len(s.streams) == 0 && len(s.subs) == 0 {
		delete(b.sessions, id)
		b.releaseWatch(id)
	}
}

// Discard 丢弃所有增量。
type Discard struct{}

func (Discard) Publish(Delta) {}
func (Discard) Subscribe(string) (<-chan Delta, func()) {
	return make(chan Delta), func() {}
}

// Follower 是 Bus 的可选接口：由订阅方告知当前产生增量的执行进程（AttemptStarted.live_endpoint），
// Bus 不必自己再读一遍日志。endpoint 为空表示当前没有执行中的 Attempt。
type Follower interface {
	SubscribeFollowing(sessionID string) (deltas <-chan Delta, follow func(endpoint string), cancel func())
}

// Endpoint 从 current 出发，按 events 推进"当前执行进程"：开始 Execution 时切换到它的进程，
// 挂起或终态时清空。
func Endpoint(current string, events []*v2.Event) string {
	for _, e := range events {
		switch p := e.GetPayload().(type) {
		case *v2.Event_ExecutionStarted:
			current = p.ExecutionStarted.GetLiveEndpoint()
		case *v2.Event_ProposalAccepted:
			switch p.ProposalAccepted.GetControlKind() {
			case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
				v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
				v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS,
				v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER:
				current = ""
			}
		case *v2.Event_ExecutionSuspended, *v2.Event_ExecutionInterrupted, *v2.Event_SessionClosed:
			current = ""
		}
	}
	return current
}
