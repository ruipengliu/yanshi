package live

import (
	"container/list"
	"context"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
)

// 结束的流只留下最近的代次水位，避免在进程存续期间累积草稿与历史 Run。
const maxRetiredStreams = 4096

type retirementKey struct {
	sessionID, streamID string
	deleted             bool
}

type retirement struct {
	key  retirementKey
	gate Gate
}

func (b *busShard) retire(r retirement) {
	if e := b.retired[r.key]; e != nil {
		e.Value = r
		b.retirementOrder.MoveToFront(e)
		return
	}
	if !r.key.deleted {
		b.retainWatch(r.key.sessionID)
	}
	b.retired[r.key] = b.retirementOrder.PushFront(r)
	if len(b.retired) > maxRetiredStreams/shardCount {
		b.removeRetired(b.retirementOrder.Back())
	}
}

func (b *busShard) removeRetired(e *list.Element) {
	k := e.Value.(retirement).key
	delete(b.retired, k)
	b.retirementOrder.Remove(e)
	if !k.deleted {
		b.releaseWatch(k.sessionID)
	}
}

// DeleteSession 清除本进程的草稿、排队帧与旧流水位，只保留有界的删除屏障。
func (b *MemBus) DeleteSession(_ context.Context, id string) error {
	b.shard(id).deleteSession(id)
	return nil
}

func (b *busShard) deleteSession(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if s := b.sessions[id]; s != nil {
		for q := range s.subs {
			q.Close()
		}
		clear(s.streams)
		clear(s.subs)
		delete(b.sessions, id)
		b.releaseWatch(id)
	}
	for k, e := range b.retired {
		if k.sessionID == id {
			b.removeRetired(e)
		}
	}
	b.retire(retirement{key: retirementKey{sessionID: id, deleted: true}})
}

type deletionWatch struct {
	refs   int
	cancel context.CancelFunc
}

// lockSession 在准入时复查删除记录。缓存存续期间由同一 Session 的观察者接管，逐片无需读存储。
func (b *busShard) lockSession(id string) bool {
	key := retirementKey{sessionID: id, deleted: true}
	b.mu.Lock()
	if b.retired[key] == nil && b.deletions != nil && b.watches[id] == nil {
		b.mu.Unlock()
		gone, err := lifecycle.Recheck(b.ctx, b.deletions, id, func(context.Context) error {
			b.deleteSession(id)
			return nil
		})
		if gone || err != nil {
			return false
		}
		b.mu.Lock()
	}
	if b.retired[key] != nil || b.ctx != nil && b.ctx.Err() != nil {
		b.mu.Unlock()
		return false
	}
	return true
}

func (b *busShard) retainWatch(id string) {
	watcher, ok := b.deletions.(lifecycle.Watcher)
	if !ok {
		return
	}
	if w := b.watches[id]; w != nil {
		w.refs++
		return
	}
	ctx, cancel := context.WithCancel(b.ctx)
	b.watches[id] = &deletionWatch{refs: 1, cancel: cancel}
	go func() {
		for ctx.Err() == nil {
			if watcher.WaitDeleted(ctx, id) == nil {
				b.deleteSession(id)
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}()
}

func (b *busShard) releaseWatch(id string) {
	if w := b.watches[id]; w != nil {
		w.refs--
		if w.refs == 0 {
			w.cancel()
			delete(b.watches, id)
		}
	}
}
