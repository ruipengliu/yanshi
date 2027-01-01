package memoutbox

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
)

func (s *Store) Read(ctx context.Context, req outbox.Request) (outbox.Page, error) {
	r, err := req.Normalize()
	if err != nil {
		return outbox.Page{}, err
	}
	if err := ctx.Err(); err != nil {
		return outbox.Page{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	start, err := s.state.Start(r)
	if err != nil {
		return outbox.Page{}, err
	}
	safeWatermark := outbox.Position{Watermark: s.nextWatermark + 1}
	if safeWatermark.Before(start) {
		return outbox.Page{}, outbox.ErrCursor
	}
	page := outbox.Page{Events: []outbox.Envelope{}}
	next := safeWatermark
	for _, row := range s.rows {
		pos := outbox.Position{Watermark: row.watermark, Ordinal: row.ordinal}
		if !start.Before(pos) || row.BusinessLine != r.BusinessLine || !slices.Contains(r.Kinds, row.Kind) {
			continue
		}
		page.Events = append(page.Events, row.Envelope)
		if len(page.Events) == r.Limit {
			next = pos
			break
		}
	}
	page.Next = s.state.Encode(r, next)
	metrics.OutboxConsumerLag.WithLabelValues("0", r.BusinessLine).Set(float64(safeWatermark.Watermark - next.Watermark))
	return page, nil
}

func (s *Store) Head(ctx context.Context, req outbox.Request) (string, error) {
	r, err := req.Normalize()
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.state.Start(r); err != nil {
		return "", err
	}
	return s.state.Encode(r, outbox.Position{Watermark: s.nextWatermark + 1}), nil
}

func (s *Store) Subscribe(bl string) (<-chan struct{}, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch := make(chan struct{}, 1)
	if s.subs[bl] == nil {
		s.subs[bl] = map[chan struct{}]bool{}
	}
	s.subs[bl][ch] = true
	return ch, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.subs[bl], ch)
		if len(s.subs[bl]) == 0 {
			delete(s.subs, bl)
		}
	}
}

func (s *Store) Maintain(ctx context.Context, nowFn func() time.Time, batch int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if batch <= 0 {
		return outbox.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	safeWatermark := s.nextWatermark + 1
	var now time.Time
	if nowFn != nil {
		now = nowFn()
	} else {
		now = time.Now()
	}
	if len(s.checkpoints) == 0 || s.checkpoints[len(s.checkpoints)-1].safeWatermark != safeWatermark {
		s.checkpoints = append(s.checkpoints, checkpoint{safeWatermark: safeWatermark, at: now})
	}
	if s.state.Target.Watermark == 0 {
		for _, cp := range s.checkpoints {
			if !cp.at.After(now.Add(-outbox.Retention)) && cp.safeWatermark > s.state.Floor.Watermark {
				s.state.Target = outbox.Position{Watermark: cp.safeWatermark}
			}
		}
	}
	if s.state.Target.Watermark == 0 {
		return nil
	}
	kept := s.rows[:0]
	removed, remaining := 0, false
	for _, row := range s.rows {
		if row.watermark < s.state.Target.Watermark {
			if removed < batch {
				delete(s.ids, row.EnvelopeID)
				removed++
				continue
			}
			remaining = true
		}
		kept = append(kept, row)
	}
	s.rows = kept
	if !remaining {
		s.state.Floor = s.state.Target
		s.state.Target = outbox.Position{}
		s.checkpoints = slices.DeleteFunc(s.checkpoints, func(cp checkpoint) bool { return cp.safeWatermark <= s.state.Floor.Watermark })
	}
	return nil
}

// RotateEpoch 只用于无法保证流连续性的重建；普通进程重启不能换世代。
func (s *Store) RotateEpoch(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state = outbox.NewStreamState()
	s.checkpoints = nil
	return nil
}

func (s *Store) Stats(ctx context.Context) (outbox.Stats, error) {
	if err := ctx.Err(); err != nil {
		return outbox.Stats{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var size int64
	for _, row := range s.rows {
		b, _ := json.Marshal(row.Envelope)
		size += int64(len(b))
	}
	return outbox.Stats{Rows: int64(len(s.rows)), Bytes: size}, nil
}
