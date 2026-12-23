package live

import "sync"

// Queue 保持下行顺序。积压时可丢普通增量，取消必须入队或以断开显式失败。
type Queue struct {
	mu     sync.Mutex
	out    chan Delta
	closed bool
	gates  map[string]*Gate
}

func NewQueue() *Queue { return &Queue{out: make(chan Delta, 256), gates: map[string]*Gate{}} }

func (q *Queue) Deltas() <-chan Delta { return q.out }

func (q *Queue) Offer(d Delta) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false
	}
	key := d.StreamKey()
	if d.Generation != 0 {
		g := q.gates[key]
		if g == nil {
			g = &Gate{}
			q.gates[key] = g
		}
		previous := g.generation
		if !g.Accept(d) {
			return true
		}
		if d.CancelID == "" && previous != 0 && d.Generation > previous {
			q.drop(func(p Delta) bool { return p.CancelID == "" && p.StreamKey() == key && p.Generation < d.Generation })
		}
	}
	if d.CancelID != "" {
		q.drop(func(p Delta) bool {
			return p.CancelID == "" && p.StreamKey() == key && p.Generation <= d.Generation
		})
		if len(q.out) == cap(q.out) {
			q.drop(func(p Delta) bool { return p.CancelID == "" })
		}
	}
	select {
	case q.out <- d:
	default:
		if d.CancelID != "" {
			q.close()
			return false
		}
	}
	return true
}

// DropSource 封住已经排队的旧来源，同时保留已经收下的控制消息。
func (q *Queue) DropSource(source string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.closed {
		q.drop(func(d Delta) bool { return d.CancelID == "" && d.Source == source })
	}
}

func (q *Queue) drop(remove func(Delta) bool) {
	if len(q.out) == 0 {
		return
	}
	var keep []Delta
	for {
		select {
		case d := <-q.out:
			if !remove(d) {
				keep = append(keep, d)
			}
		default:
			for _, d := range keep {
				q.out <- d
			}
			return
		}
	}
}

func (q *Queue) close() {
	if !q.closed {
		q.drop(func(Delta) bool { return true })
		close(q.out)
		q.closed = true
	}
}

func (q *Queue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.close()
}
