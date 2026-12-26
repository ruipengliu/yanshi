package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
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
	start    time.Time
	duration time.Duration
	mu       sync.Mutex
	runs     []benchRun
	errs     map[string]int
	lastErr  map[string]string
}

type benchRun struct {
	submitLatency time.Duration
	status        string
	submitted     time.Time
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
	if !r.sampled(run.submitted) {
		return
	}
	r.mu.Lock()
	r.runs = append(r.runs, run)
	r.mu.Unlock()
}

func (r *benchRecorder) brief() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	recent := 0
	for _, run := range r.runs {
		if time.Since(run.submitted.Add(run.lag+run.latency)) < 5*time.Second {
			recent++
		}
	}
	return fmt.Sprintf("runs=%d  last5s=%.1f/s  errors=%v", len(r.runs), float64(recent)/5, r.errs)
}

type benchResult struct {
	// completed 与 LatencyMs 均以首条公开回复为准，不能推断执行已结束。
	SuccessEvent      string
	SubmitMs          map[string]float64
	Sessions, Servers int
	Parameters        benchParameters
	SuccessRate       float64
	TTFTSamples       int
	MissingTTFT       int
	ArrivalLagMs      map[string]float64
	Seconds           float64
	Runs              map[string]int
	RunsPerSecond     float64
	LatencyMs         map[string]float64
	TTFTMs            map[string]float64
	Errors            map[string]int
	ErrorSamples      map[string]string
	Timeline          []benchSecond
}

type benchSecond struct {
	Second       int
	Completed    int
	MaxLatencyMs float64
}

func percentiles(ds []time.Duration) map[string]float64 {
	if len(ds) == 0 {
		return nil
	}
	slices.Sort(ds)
	at := func(q float64) float64 { return float64(ds[int(q*float64(len(ds)-1))].Microseconds()) / 1000 }
	return map[string]float64{"p50": at(0.5), "p90": at(0.9), "p95": at(0.95), "p99": at(0.99), "max": at(1)}
}

func (r *benchRecorder) result(sessions, servers int) benchResult {
	r.mu.Lock()
	defer r.mu.Unlock()
	res := benchResult{SuccessEvent: "first_output_delivered", Sessions: sessions, Servers: servers, Runs: map[string]int{}, Errors: r.errs, ErrorSamples: r.lastErr}
	var lat, ttft, lag, submit []time.Duration
	lastSecond := int(r.duration.Seconds())
	seconds := map[int]*benchSecond{}
	for _, run := range r.runs {
		res.Runs[run.status]++
		if run.submitLatency > 0 {
			submit = append(submit, run.submitLatency)
		}
		done := run.submitted.Add(run.lag + run.latency)
		lag = append(lag, run.lag)
		if run.status != "completed" {
			continue
		}
		lat = append(lat, run.latency)
		if run.ttft > 0 {
			ttft = append(ttft, run.ttft)
		} else {
			res.MissingTTFT++
		}
		sec := int(done.Sub(r.start).Seconds())
		lastSecond = max(lastSecond, sec)
		s := seconds[sec]
		if s == nil {
			s = &benchSecond{Second: sec}
			seconds[sec] = s
		}
		s.Completed++
		s.MaxLatencyMs = max(s.MaxLatencyMs, float64(run.latency.Milliseconds()))
	}
	res.Seconds = r.duration.Seconds()
	if len(r.runs) > 0 {
		res.SuccessRate = float64(res.Runs["completed"]) / float64(len(r.runs))
	}
	res.TTFTSamples = len(ttft)
	res.SubmitMs = percentiles(submit)
	res.ArrivalLagMs = percentiles(lag)
	if res.Seconds > 0 {
		res.RunsPerSecond = float64(res.Runs["completed"]) / res.Seconds
	}
	res.LatencyMs, res.TTFTMs = percentiles(lat), percentiles(ttft)
	for sec := 0; sec <= lastSecond; sec++ {
		if s := seconds[sec]; s != nil {
			res.Timeline = append(res.Timeline, *s)
		} else {
			res.Timeline = append(res.Timeline, benchSecond{Second: sec})
		}
	}
	return res
}
