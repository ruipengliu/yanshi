package wsgateway

import "sync"

// 一条连接只跟踪每个调用最新一次投递。读写循环只在改动小表时互斥，锁外执行存储和网络操作。
type deliveries struct {
	mu   sync.Mutex
	sent map[string]delivery
}

type delivery struct {
	epoch, number uint64
	answered      bool
}

func (d *deliveries) begin(id string, epoch, number uint64) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if prev, ok := d.sent[id]; ok && (prev.epoch > epoch || prev.epoch == epoch && prev.number >= number) {
		return false
	}
	if d.sent == nil {
		d.sent = make(map[string]delivery)
	}
	d.sent[id] = delivery{epoch: epoch, number: number}
	return true
}

// 先标记本次回执，再由 Hub 校验并撤下收件箱条目。旧投递的回执不可吞掉新投递的撤回。
// 校验或持久化失败时连接关闭，不发送确认，下一条连接从持久收件箱恢复。
func (d *deliveries) answer(id string, epoch, number uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if prev, ok := d.sent[id]; ok && prev.epoch == epoch && prev.number == number {
		prev.answered = true
		d.sent[id] = prev
	}
}

func (d *deliveries) withdrawn(live map[string]bool) []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	var cancelled []string
	for id, prev := range d.sent {
		if !live[id] {
			delete(d.sent, id)
			if !prev.answered {
				cancelled = append(cancelled, id)
			}
		}
	}
	return cancelled
}
