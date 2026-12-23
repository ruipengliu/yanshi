package live

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
)

func drain(ch <-chan Delta) []Delta {
	var out []Delta
	for {
		select {
		case d := <-ch:
			out = append(out, d)
		default:
			return out
		}
	}
}

// TestLateSubscriberGetsSnapshot：订阅时正在生成的消息先以一条 Snapshot 补发全文；
// 结束标记清除草稿；新的生成（不同的 AfterSeq）重新开始累积。
func TestLateSubscriberGetsSnapshot(t *testing.T) {
	b := NewMemBus()
	pub := func(after uint64, text string) {
		b.Publish(Delta{SessionID: "ses_v1_000_000_s", RunID: "r", Attempt: 1, AfterSeq: after, Text: text})
	}
	pub(5, "hello ")
	pub(5, "world")
	ch, cancel := b.Subscribe("ses_v1_000_000_s")
	defer cancel()
	got := drain(ch)
	if len(got) != 1 || !got[0].Snapshot || got[0].Text != "hello world" || got[0].AfterSeq != 5 {
		t.Fatalf("late subscriber got %+v", got)
	}

	b.Publish(Delta{SessionID: "ses_v1_000_000_s", RunID: "r", Attempt: 1, AfterSeq: 5, End: true})
	ch2, cancel2 := b.Subscribe("ses_v1_000_000_s")
	defer cancel2()
	if got := drain(ch2); len(got) != 0 {
		t.Fatalf("nothing should be replayed after the end marker, got %+v", got)
	}

	pub(7, "next")
	pub(8, "other") // 没有结束标记就换了位置（例如被接管）：重新开始
	ch3, cancel3 := b.Subscribe("ses_v1_000_000_s")
	defer cancel3()
	if got := drain(ch3); len(got) != 1 || got[0].Text != "other" || got[0].AfterSeq != 8 {
		t.Fatalf("snapshot after a new generation started = %+v", got)
	}
}

func TestOverflowedDraftIsNotReplayed(t *testing.T) {
	b := NewMemBus()
	b.Publish(Delta{SessionID: "ses_v1_000_000_s", AfterSeq: 1, Text: strings.Repeat("x", maxDraft)})
	b.Publish(Delta{SessionID: "ses_v1_000_000_s", AfterSeq: 1, Text: "y"})
	ch, cancel := b.Subscribe("ses_v1_000_000_s")
	defer cancel()
	if got := drain(ch); len(got) != 0 {
		t.Fatal("an incomplete draft must not be replayed as a snapshot")
	}
}

// TestSnapshotAndDeltasNeitherGapNorOverlap：发布与订阅并发时，Snapshot 加上其后的增量恰好是完整文本。
func TestSnapshotAndDeltasNeitherGapNorOverlap(t *testing.T) {
	for range 50 {
		b := NewMemBus()
		const n = 200
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range n {
				b.Publish(Delta{SessionID: "ses_v1_000_000_s", AfterSeq: 1, Text: string(rune('a' + i%26))})
			}
		}()
		ch, cancel := b.Subscribe("ses_v1_000_000_s")
		wg.Wait()
		var text strings.Builder
		for _, d := range drain(ch) {
			text.WriteString(d.Text)
		}
		cancel()
		var want strings.Builder
		for i := range n {
			want.WriteRune(rune('a' + i%26))
		}
		if text.String() != want.String() {
			t.Fatalf("draft = %q, want %q", text.String(), want.String())
		}
	}
}

// TestSnapshotCarriesReasoning：晚加入者补齐思考过程与正文，二者分开（ADR-0034）。
func TestSnapshotCarriesReasoning(t *testing.T) {
	b := NewMemBus()
	b.Publish(Delta{SessionID: "ses_v1_000_000_s", RunID: "r", Attempt: 1, AfterSeq: 3, Reasoning: "先想"})
	b.Publish(Delta{SessionID: "ses_v1_000_000_s", RunID: "r", Attempt: 1, AfterSeq: 3, Reasoning: "一想"})
	b.Publish(Delta{SessionID: "ses_v1_000_000_s", RunID: "r", Attempt: 1, AfterSeq: 3, Text: "答案"})
	ch, cancel := b.Subscribe("ses_v1_000_000_s")
	defer cancel()
	if got := drain(ch); len(got) != 1 || !got[0].Snapshot || got[0].Reasoning != "先想一想" || got[0].Text != "答案" {
		t.Fatalf("late subscriber got %+v", got)
	}
}

func TestGenerationFencesDraftsAndFullQueues(t *testing.T) {
	b := NewMemBus()
	old := Delta{SessionID: "s", RunID: "run", StreamID: "run", Attempt: 1, Generation: 1<<32 | 1, ChunkSeq: 1, Text: "old"}
	next := old
	next.Generation, next.Text = old.Generation+1, "new"
	other := next
	other.RunID, other.StreamID, other.Text = "other", "other", "other"
	b.Publish(old)
	b.Publish(next)
	b.Publish(other)
	old.ChunkSeq++
	b.Publish(old)
	old.End = true
	b.Publish(old)
	ch, stop := b.Subscribe("s")
	defer stop()
	snapshots := map[string]Delta{}
	for _, d := range drain(ch) {
		snapshots[d.StreamID] = d
	}
	if got := snapshots["run"]; !got.Snapshot || got.Generation != next.Generation || got.ChunkSeq != 1 || got.Text != "new" ||
		snapshots["other"].Text != "other" {
		t.Fatalf("快照 = %+v", snapshots)
	}
	for i := 0; i < cap(ch); i++ {
		next.ChunkSeq++
		b.Publish(next)
	}
	cancelled := next.Cancel("interrupted")
	b.Publish(cancelled)
	next.ChunkSeq++
	b.Publish(next)
	next.End = true
	b.Publish(next)
	got := drain(ch)
	if len(got) != 1 || got[0].CancelID != cancelled.CancelID || got[0].Generation != cancelled.Generation {
		t.Fatalf("取消后收到 %d 帧，首帧 %+v", len(got), got)
	}
}

func TestControlOnlyOverflowDisconnects(t *testing.T) {
	q := NewQueue()
	d := Delta{SessionID: "s", RunID: "r", StreamID: "r", Generation: 1}
	for range cap(q.Deltas()) {
		if !q.Offer(d.Cancel("test")) {
			t.Fatal("控制队列过早断开")
		}
		d.Generation++
	}
	if q.Offer(d.Cancel("test")) {
		t.Fatal("应在控制队列溢出时断开")
	}
	if _, ok := <-q.Deltas(); ok {
		t.Fatal("控制队列未关闭")
	}
}

func TestMemBusReclaimsEndedRuns(t *testing.T) {
	b := NewMemBus()
	ended := Delta{SessionID: "recent", RunID: "run", Generation: 1<<32 | 1, ChunkSeq: 1, Text: "draft"}
	for i := 0; i < 5000; i++ {
		d := ended
		d.SessionID = fmt.Sprint(i)
		b.Publish(d)
		d.Text, d.End = "", true
		b.Publish(d)
	}
	// 终帧之后全局只需要有界的轻量水位，不能保留空 Session 与流对象。
	if got := len(b.sessions); got != 0 {
		t.Fatalf("结束后仍有 %d 个 Session", got)
	}
	if got := len(b.retired); got == 0 || got >= 5000 {
		t.Fatalf("结束流未保留有界水位：%d", got)
	}
	b.Publish(ended)
	end := ended
	end.Text, end.End = "", true
	b.Publish(end)
	late := ended
	late.ChunkSeq++
	b.Publish(late)
	ch, stop := b.Subscribe(ended.SessionID)
	defer stop()
	if got := drain(ch); len(got) != 0 {
		t.Fatalf("迟到旧片复活了草稿：%+v", got)
	}
	ended.Generation++
	b.Publish(ended)
	if got := drain(ch); len(got) != 1 || got[0].Generation != ended.Generation {
		t.Fatalf("后继代次未恢复：%+v", got)
	}
}

func TestMemBusSessionDeletionPurgesLiveState(t *testing.T) {
	b := NewMemBus()
	d := Delta{SessionID: "deleted", RunID: "run", Generation: 1<<32 | 1, ChunkSeq: 1, Text: "draft"}
	b.Publish(d)
	ch, stop := b.Subscribe(d.SessionID)
	defer stop()
	if err := b.DeleteSession(t.Context(), d.SessionID); err != nil {
		t.Fatal(err)
	}
	if _, open := <-ch; open {
		t.Fatal("删除后仍有实时数据待写出")
	}
	d.Generation++
	b.Publish(d)
	if got := len(b.sessions); got != 0 {
		t.Fatalf("删除后仍有 %d 个 Session", got)
	}
}

func TestMemBusFollowsSessionDeletion(t *testing.T) {
	d := lifecycle.NewMemDeletions()
	b := NewMemBusWithDeletions(t.Context(), d)
	msg := Delta{SessionID: "deleted", RunID: "completed", Generation: 1, ChunkSeq: 1, Text: "previous"}
	b.Publish(msg)
	msg.End = true
	b.Publish(msg)
	msg.End, msg.RunID = false, "active"
	b.Publish(msg)
	ch, stop := b.Subscribe(msg.SessionID)
	defer stop()
	<-ch
	if _, err := d.Mark(t.Context(), &lifecycle.Tombstone{SessionID: msg.SessionID, BusinessLine: "bl", RequestedAt: time.Unix(1, 0)}); err != nil {
		t.Fatal(err)
	}
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("删除时仍收到实时帧")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("总线未跟随删除记录")
	}
	msg.Generation++
	b.Publish(msg)
	b.mu.Lock()
	defer b.mu.Unlock()
	for key := range b.retired {
		if key.sessionID == msg.SessionID && !key.deleted {
			t.Fatalf("删除后残留流水位：%+v", key)
		}
	}
	if b.sessions[msg.SessionID] != nil || b.watches[msg.SessionID] != nil {
		t.Fatal("删除后仍有实时缓存或观察者")
	}
}
