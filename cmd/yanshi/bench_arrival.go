package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/server"
)

type benchLoad struct {
	warmup, duration, burstDuration time.Duration
	rate, burstRate                 float64
}

type arrivalPhase struct {
	start time.Duration
	first int
	rate  float64
}

// benchArrivalPlan 将计划到达数与预建的会话数分开。各阶段共享同一只时钟与订阅池，
// 切换速率时既不等待积压排空，也不允许两个执行争用同一个订阅。
type benchArrivalPlan struct {
	sessions, count, measured int
	reuse                     bool
	phases                    []arrivalPhase
}

func (load benchLoad) plan(sessions int, reuse bool) (benchArrivalPlan, error) {
	const maxSpan = 7 * 24 * time.Hour
	p := benchArrivalPlan{sessions: sessions, reuse: reuse}
	if sessions <= 0 || load.duration <= 0 || load.warmup < 0 || load.warmup > maxSpan-load.duration {
		return p, errors.New("bench requires positive sessions and duration, up to seven days including warmup")
	}
	for _, rate := range []float64{load.rate, load.burstRate} {
		if math.IsNaN(rate) || rate < 0 || rate > 1e6 {
			return p, errors.New("bench rate must be between 0 and 1000000")
		}
	}
	if load.burstRate != 0 || load.burstDuration != 0 {
		if load.rate == 0 || load.burstRate <= load.rate || load.burstDuration <= 0 || load.burstDuration >= load.duration {
			return p, errors.New("burst requires 0 < rate < burst-rate and 0 < burst-duration < duration")
		}
	}
	if load.rate == 0 && reuse {
		return p, errors.New("-reuse-sessions requires -rate > 0")
	}
	if load.rate > 0 {
		var offset time.Duration
		for i, span := range []time.Duration{load.warmup, load.burstDuration, load.duration - load.burstDuration} {
			if span == 0 {
				continue
			}
			rate := load.rate
			if i == 1 {
				rate = load.burstRate
			}
			phase := arrivalPhase{start: offset, first: p.count, rate: rate}
			n := max(1, math.Ceil(span.Seconds()*rate))
			if n >= float64(math.MaxInt-p.count) {
				return p, errors.New("arrival count exceeds integer range")
			}
			count := int(n)
			// 边界以纳秒时钟为准，避免 1.1 秒 × 100 向上取整成 111 次。
			if phase.offset(count-1) >= span {
				count--
			}
			p.phases = append(p.phases, phase)
			p.count += count
			if i != 0 {
				p.measured += count
			}
			offset += span
		}
		if !reuse {
			p.sessions = p.count
		}
	}
	if p.sessions > 100_000 {
		return p, errors.New("bench exceeds 100000 subscriptions, reduce load or reuse sessions")
	}
	return p, nil
}

func (phase arrivalPhase) offset(i int) time.Duration {
	return time.Duration(math.Round(float64(i) * float64(time.Second) / phase.rate))
}

func (p benchArrivalPlan) due(i int) time.Duration {
	for j := len(p.phases) - 1; j >= 0; j-- {
		if phase := p.phases[j]; i >= phase.first {
			return phase.start + phase.offset(i-phase.first)
		}
	}
	panic("invalid arrival index")
}

func (p benchArrivalPlan) run(users []*benchUser, start time.Time, rec *benchRecorder, work *sync.WaitGroup) {
	free := make(chan *benchUser, len(users))
	for _, u := range users {
		free <- u
	}
	for i := range p.count {
		due := start.Add(p.due(i))
		if delay := time.Until(due); delay > 0 {
			time.Sleep(delay)
		}
		select {
		case u := <-free:
			work.Go(func() {
				u.runOne(due)
				if p.reuse {
					free <- u
				}
			})
		default:
			rec.record(benchRun{submitted: due, lag: max(0, time.Since(due)), status: "client_capacity"})
		}
	}
}

// runBenchEcho 只在独立压测子命令中运行，输出给临时目录加载的本地目标。
// 复用开发回显的请求校验和流式回复，不改变服务端的外部目标配置。
func runBenchEcho(ctx context.Context, out io.Writer) error {
	t, stop, err := server.StartDevDecider()
	if err != nil {
		return err
	}
	defer stop()
	if _, err := fmt.Fprintf(out, `targets:
  - business_line: bench
    id: bench
    version: "1"
    default: true
    decider:
      url: %s
      timeout: %s
      guarantee_tier: %s
      streaming: true
`, t.Decider.URL, t.Decider.Timeout, t.Decider.GuaranteeTier); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}
