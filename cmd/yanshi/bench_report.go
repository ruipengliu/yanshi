package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

type benchParameters struct {
	Servers                      []string
	Sessions, Users              int
	ReuseSessions                bool
	Rate, BurstRate              float64
	BurstDuration                string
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

func benchFailure(err error) string {
	var status *kernel.StatusError
	if errors.As(err, &status) {
		if status.Status == 429 || status.Status == 503 {
			return fmt.Sprint(status.Status)
		}
		if status.Status == 504 {
			return "timeout"
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	return "failed"
}

type benchGroupStats struct {
	last      time.Time
	runs      map[string]int
	retries   int
	planned   int
	scheduled benchHistogram
}

func (g *benchGroupStats) observe(run benchRun) {
	if g.runs == nil {
		g.runs = make(map[string]int)
	}
	g.runs[run.status]++
	g.planned++
	g.retries += run.retries
	if run.status == "completed" {
		g.scheduled.add(run.lag + run.latency)
	}
	if run.started() && run.finishedAt().After(g.last) {
		g.last = run.finishedAt()
	}
}

func (g *benchGroupStats) result() benchGroup {
	return benchGroup{Runs: maps.Clone(g.runs), Retries: g.retries, Planned: g.planned,
		Completed: g.scheduled.n, ScheduledLatencyMs: g.scheduled.percentiles()}
}

type benchRecorder struct {
	firstOutput                           bool
	start                                 time.Time
	duration, burstDuration               time.Duration
	mu                                    sync.Mutex
	stats                                 benchResult
	lag, submit, latency, scheduled, ttft benchHistogram
	minutes                               []benchGroupStats
	burst, recovery                       benchGroupStats
	recent                                int
	errs                                  map[string]int
	lastErr                               map[string]string
}

type benchRun struct {
	retries       int
	duplicate     bool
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
		case signal, ok := <-signals:
			if !ok {
				run.status, run.latency = "stream_closed", time.Since(t0)
				break loop
			}
			if signal.execID != execID || signal.at.Before(t0) {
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

func (r *benchRecorder) minuteCount() int {
	return int((r.duration + time.Minute - 1) / time.Minute)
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
	defer r.mu.Unlock()
	sampled := r.sampled(run.submitted)
	r.stats.observeWindow(run, r.start, r.start.Add(r.duration), sampled)
	if run.status == "completed" {
		r.recent++
	}
	if !sampled {
		return
	}
	if r.stats.Runs == nil {
		r.stats.Runs = make(map[string]int)
	}
	r.stats.Runs[run.status]++
	r.stats.Window.Planned++
	r.stats.Window.Retries += run.retries
	if run.duplicate {
		r.stats.Window.DuplicateReceipts++
	}
	minute := int(run.submitted.Sub(r.start) / time.Minute)
	if r.minutes == nil {
		r.minutes = make([]benchGroupStats, r.minuteCount())
	}
	r.minutes[minute].observe(run)
	if r.burstDuration > 0 {
		if run.submitted.Before(r.start.Add(r.burstDuration)) {
			r.burst.observe(run)
		} else {
			r.recovery.observe(run)
		}
	}
	r.lag.add(run.lag)
	if run.submitLatency > 0 {
		r.submit.add(run.submitLatency)
	}
	if run.status != "completed" {
		return
	}
	r.latency.add(run.latency)
	r.scheduled.add(run.lag + run.latency)
	if run.ttft > 0 {
		r.ttft.add(run.ttft)
	} else {
		r.stats.MissingTTFT++
	}
}

// 长测每次报告只读计数器，避免在锁内扫描所有历史样本。
func (r *benchRecorder) brief(elapsed time.Duration) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	recent := r.recent
	r.recent = 0
	return fmt.Sprintf("completed=%d  recent=%.1f/s  non_success=%d retries=%d stream_errors=%d", r.stats.Runs["completed"], float64(recent)/elapsed.Seconds(), r.stats.Window.Planned-r.stats.Runs["completed"], r.stats.Window.Retries, r.errs["stream"])
}

func (r benchRun) started() bool {
	return r.status != "client_capacity" && !strings.HasPrefix(r.status, "setup_")
}
func (r benchRun) startedAt() time.Time  { return r.submitted.Add(r.lag) }
func (r benchRun) finishedAt() time.Time { return r.startedAt().Add(r.latency) }

type benchResult struct {
	PercentilePrecision string
	SuccessEvent        string
	SubmitMs            map[string]float64
	Sessions, Servers   int
	ReadySessions       int
	Parameters          benchParameters
	Window              benchWindow
	SuccessRate         float64
	TTFTSamples         int
	MissingTTFT         int
	ArrivalLagMs        map[string]float64
	Seconds             float64
	Runs                map[string]int
	RunsPerSecond       float64
	LatencyMs           map[string]float64
	ScheduledLatencyMs  map[string]float64
	TTFTMs              map[string]float64
	Errors              map[string]int
	ErrorSamples        map[string]string
	WindowStart         time.Time
	Timeline            []benchSecond
	Minutes             []benchMinute
	Phases              []benchPhase `json:",omitempty"`
}

// benchWindow 按真实发生时间计数，窗口左闭右开。预热任务可能跨入，采样任务可能跨出。
// Runs、成功率和分位数则跟随窗口内计划到达的请求，包含这些请求在收尾阶段的结果。
type benchWindow struct {
	Retries             int // 采样期内计划的输入在另一节点上实际发起的额外尝试
	DuplicateReceipts   int // 网关确认这次提交命中原输入回执
	Planned             int
	ClientLimited       int
	Started             int
	StartedFromWarmup   int // 预热期计划、采样期才实际发出的请求
	Completed           int
	Failed              int
	CompletedFromWarmup int
	InFlightAtStart     int
	InFlightAtEnd       int
	LateStarts          int     // 窗口内计划、窗口结束后才发出
	LateCompletions     int     // 窗口内计划、窗口结束后才成功
	DrainMs             float64 // 到所有请求结束还需多久，包含失败与超时
}

// 分钟样本按计划时间归组，与整窗成功率、分位数口径一致。跨窗完成和
// 客户端容量不足的请求仍属于原来的分钟。实际发生的进出流量另见 Timeline。
type benchGroup struct {
	Runs                        map[string]int
	Retries, Planned, Completed int
	ScheduledLatencyMs          map[string]float64
}

type benchMinute struct {
	Minute int
	benchGroup
}

type benchPhase struct {
	Name    string
	DrainMs float64
	benchGroup
}

func (g *benchGroupStats) phase(name string, end time.Time) benchPhase {
	return benchPhase{Name: name, DrainMs: millis(max(0, g.last.Sub(end))), benchGroup: g.result()}
}

type benchSecond struct {
	Second        int
	Planned       int
	ClientLimited int
	Started       int
	Completed     int
	Failed        int
	InFlight      int
	MaxLatencyMs  float64
}

func millis(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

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
		bin := res.second(run.submitted.Sub(begin))
		bin.Planned++
		if run.status == "client_capacity" {
			w.ClientLimited++
			bin.ClientLimited++
		}
	}
	start, done := run.startedAt(), run.finishedAt()
	success := run.status == "completed"
	// 建会话、建订阅失败时没有实际发出请求，只计入计划和最终失败分类。
	if !run.started() {
		return
	}
	if start.Before(begin) {
		w.InFlightAtStart++
	} else {
		res.second(start.Sub(begin)).Started++
		if start.Before(end) {
			w.Started++
			if !sampled {
				w.StartedFromWarmup++
			}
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
	res := r.stats
	res.Runs = maps.Clone(r.stats.Runs)
	if res.Runs == nil {
		res.Runs = map[string]int{}
	}
	res.Errors, res.ErrorSamples = maps.Clone(r.errs), maps.Clone(r.lastErr)
	res.Timeline = slices.Clone(r.stats.Timeline)
	res.Minutes = make([]benchMinute, r.minuteCount())
	res.Sessions, res.Servers = sessions, servers
	res.PercentilePrecision = "microseconds, rounded up to 4 significant digits"
	res.SuccessEvent = "execution_done"
	if r.firstOutput {
		res.SuccessEvent = "first_output_delivered"
	}
	res.Seconds = r.duration.Seconds()
	w := &res.Window
	res.WindowStart = r.start.UTC()
	w.InFlightAtEnd = w.InFlightAtStart + w.Started - w.Completed - w.Failed
	if w.Planned > 0 {
		res.SuccessRate = float64(res.Runs["completed"]) / float64(w.Planned)
	}
	if res.Seconds > 0 {
		res.RunsPerSecond = float64(w.Completed) / res.Seconds
		res.second(r.duration - time.Nanosecond)
	}
	res.TTFTSamples = r.ttft.n
	res.SubmitMs = r.submit.percentiles()
	res.ArrivalLagMs = r.lag.percentiles()
	res.LatencyMs, res.TTFTMs = r.latency.percentiles(), r.ttft.percentiles()
	res.ScheduledLatencyMs = r.scheduled.percentiles()
	for i := range res.Minutes {
		res.Minutes[i].Minute = i
		if r.minutes != nil {
			res.Minutes[i].benchGroup = r.minutes[i].result()
		}
	}
	if r.burstDuration > 0 {
		res.Phases = []benchPhase{
			r.burst.phase("burst", r.start.Add(r.burstDuration)),
			r.recovery.phase("recovery", r.start.Add(r.duration)),
		}
	}
	active := w.InFlightAtStart
	for i := range res.Timeline {
		bin := &res.Timeline[i]
		active += bin.Started - bin.Completed - bin.Failed
		bin.InFlight = active
	}
	return res
}
