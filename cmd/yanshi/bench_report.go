package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

type benchParameters struct {
	Servers                      []string
	Sessions                     int
	Rate                         float64
	Duration, Warmup, RunTimeout string
	Target                       string
	Authenticated                bool
}

// benchSignal 是 SSE 中与压测相关的信号：某个 Execution 的首个增量或终态。
type benchSignal struct {
	execID, status string
	delta          bool
	at             time.Time
}

type benchHTTPError int

func (e benchHTTPError) Error() string { return fmt.Sprintf("HTTP status %d", e) }

func benchFailure(err error) string {
	var status benchHTTPError
	if errors.As(err, &status) {
		if status == 429 || status == 503 {
			return fmt.Sprint(int(status))
		}
		if status == 504 {
			return "timeout"
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	return "failed"
}

type benchRecorder struct {
	firstOutput bool
	start       time.Time
	duration    time.Duration
	mu          sync.Mutex
	runs        []benchRun
	errs        map[string]int
	lastErr     map[string]string
}

type benchRun struct {
	submitLatency time.Duration
	status        string
	submitted     time.Time // 计划到达时间，实际发起时间还要加上 lag
	latency       time.Duration
	ttft          time.Duration
	lag           time.Duration
}

func (r *benchRecorder) fail(kind string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.errs == nil {
		r.errs, r.lastErr = map[string]int{}, map[string]string{}
	}
	r.errs[kind]++
	r.lastErr[kind] = benchFailure(err)
}

func (r *benchRecorder) wait(ctx context.Context, execID string, t0 time.Time, run benchRun, signals <-chan benchSignal) {
loop:
	for {
		select {
		case signal := <-signals:
			if signal.execID != execID {
				continue
			}
			if signal.delta {
				if run.ttft == 0 {
					run.ttft = signal.at.Sub(t0)
				}
				continue
			}
			run.status, run.latency = signal.status, signal.at.Sub(t0)
			break loop
		case <-ctx.Done():
			run.status, run.latency = "timeout", time.Since(t0)
			break loop
		}
	}
	r.record(run)
}

func (r *benchRecorder) sampled(at time.Time) bool {
	return !at.Before(r.start) && at.Before(r.start.Add(r.duration))
}

func (r *benchRecorder) record(run benchRun) {
	// 预热期间发出、采样开始后才完成的请求也占用处理能力。
	if !run.submitted.Before(r.start.Add(r.duration)) || run.finishedAt().Before(r.start) {
		return
	}
	r.mu.Lock()
	r.runs = append(r.runs, run)
	r.mu.Unlock()
}

func (r *benchRecorder) brief() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	recent, completed := 0, 0
	for _, run := range r.runs {
		if run.status != "completed" {
			continue
		}
		if r.sampled(run.submitted) {
			completed++
		}
		if now.Sub(run.finishedAt()) < 5*time.Second {
			recent++
		}
	}
	return fmt.Sprintf("completed=%d  last5s=%.1f/s  errors=%v", completed, float64(recent)/5, r.errs)
}

func (r benchRun) startedAt() time.Time  { return r.submitted.Add(r.lag) }
func (r benchRun) finishedAt() time.Time { return r.startedAt().Add(r.latency) }

type benchResult struct {
	SuccessEvent       string
	SubmitMs           map[string]float64
	Sessions, Servers  int
	Parameters         benchParameters
	Window             benchWindow
	SuccessRate        float64
	TTFTSamples        int
	MissingTTFT        int
	ArrivalLagMs       map[string]float64
	Seconds            float64
	Runs               map[string]int
	RunsPerSecond      float64
	LatencyMs          map[string]float64
	ScheduledLatencyMs map[string]float64
	TTFTMs             map[string]float64
	Errors             map[string]int
	ErrorSamples       map[string]string
	Timeline           []benchSecond
}

// benchWindow 按真实发生时间计数，窗口左闭右开。预热任务可能跨入，采样任务可能跨出。
// Runs、成功率和分位数则跟随窗口内计划到达的请求，包含这些请求在收尾阶段的结果。
type benchWindow struct {
	Planned             int
	Started             int
	Completed           int
	Failed              int
	CompletedFromWarmup int
	InFlightAtStart     int
	InFlightAtEnd       int
	LateStarts          int     // 窗口内计划、窗口结束后才发出
	LateCompletions     int     // 窗口内计划、窗口结束后才成功
	DrainMs             float64 // 到所有请求结束还需多久，包含失败与超时
}

type benchSecond struct {
	Second       int
	Planned      int
	Started      int
	Completed    int
	Failed       int
	InFlight     int
	MaxLatencyMs float64
}

func millis(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func percentiles(ds []time.Duration) map[string]float64 {
	if len(ds) == 0 {
		return nil
	}
	slices.Sort(ds)
	// 最近秩法。小样本时 p99 也能反映最慢的那条请求。
	at := func(p int) float64 { return millis(ds[(len(ds)*p-1)/100]) }
	return map[string]float64{"p50": at(50), "p90": at(90), "p95": at(95), "p99": at(99), "max": at(100)}
}

func (res *benchResult) second(elapsed time.Duration) *benchSecond {
	sec := int(elapsed / time.Second)
	for len(res.Timeline) <= sec {
		res.Timeline = append(res.Timeline, benchSecond{Second: len(res.Timeline)})
	}
	return &res.Timeline[sec]
}

// 时间线包含收尾，窗口汇总只统计窗口内的发起与结束。计时保留纳秒精度，不能用整秒桶判断边界。
func (res *benchResult) observeWindow(run benchRun, begin, end time.Time, sampled bool) {
	w := &res.Window
	if sampled {
		res.second(run.submitted.Sub(begin)).Planned++
	}
	start, done := run.startedAt(), run.finishedAt()
	success := run.status == "completed"
	// 建会话、建订阅失败时没有实际发出请求，只计入计划和最终失败分类。
	if strings.HasPrefix(run.status, "setup_") {
		return
	}
	if start.Before(begin) {
		w.InFlightAtStart++
	} else {
		res.second(start.Sub(begin)).Started++
		if start.Before(end) {
			w.Started++
		} else if sampled {
			w.LateStarts++
		}
	}
	bin := res.second(done.Sub(begin))
	if success {
		bin.Completed++
		bin.MaxLatencyMs = max(bin.MaxLatencyMs, millis(run.latency))
	} else {
		bin.Failed++
	}
	if !done.Before(end) {
		w.DrainMs = max(w.DrainMs, millis(done.Sub(end)))
		if sampled && success {
			w.LateCompletions++
		}
	} else if success {
		w.Completed++
		if !sampled {
			w.CompletedFromWarmup++
		}
	} else {
		w.Failed++
	}
}

func (r *benchRecorder) result(sessions, servers int) benchResult {
	r.mu.Lock()
	defer r.mu.Unlock()
	res := benchResult{Sessions: sessions, Servers: servers, Runs: map[string]int{}, Errors: r.errs, ErrorSamples: r.lastErr}
	res.SuccessEvent = "execution_done"
	if r.firstOutput {
		res.SuccessEvent = "first_output_delivered"
	}
	res.Seconds = r.duration.Seconds()
	w := &res.Window
	var lat, scheduled, ttft, lag, submit []time.Duration
	for _, run := range r.runs {
		sampled := r.sampled(run.submitted)
		res.observeWindow(run, r.start, r.start.Add(r.duration), sampled)
		if sampled {
			w.Planned++
			if run.submitLatency > 0 {
				submit = append(submit, run.submitLatency)
			}
			res.Runs[run.status]++
			lag = append(lag, run.lag)
			if run.status == "completed" {
				lat = append(lat, run.latency)
				scheduled = append(scheduled, run.lag+run.latency)
				if run.ttft > 0 {
					ttft = append(ttft, run.ttft)
				} else {
					res.MissingTTFT++
				}
			}
		}
	}
	w.InFlightAtEnd = w.InFlightAtStart + w.Started - w.Completed - w.Failed
	if w.Planned > 0 {
		res.SuccessRate = float64(res.Runs["completed"]) / float64(w.Planned)
	}
	if res.Seconds > 0 {
		res.RunsPerSecond = float64(w.Completed) / res.Seconds
		res.second(r.duration - time.Nanosecond)
	}
	res.TTFTSamples = len(ttft)
	res.SubmitMs = percentiles(submit)
	res.ArrivalLagMs = percentiles(lag)
	res.LatencyMs, res.TTFTMs = percentiles(lat), percentiles(ttft)
	res.ScheduledLatencyMs = percentiles(scheduled)
	active := w.InFlightAtStart
	for i := range res.Timeline {
		bin := &res.Timeline[i]
		active += bin.Started - bin.Completed - bin.Failed
		bin.InFlight = active
	}
	return res
}
