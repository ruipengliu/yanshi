package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

// benchCmd 先准备 Session 与订阅；开放式按固定计划提交，测量中不等上一条完成。
func benchCmd(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	servers := fs.String("servers", "http://127.0.0.1:8080", "API 地址，逗号分隔；Session 轮流分配")
	sessions := fs.Int("sessions", 50, "闭环并发 Session（EndUser）数")
	duration := fs.Duration("duration", 30*time.Second, "采样时长，不含预热与收尾")
	warmup := fs.Duration("warmup", 0, "同负载预热时长，预热提交不计入报告")
	rate := fs.Float64("rate", 0, "每秒请求提交数；大于 0 时按固定计划开放式到达")
	targetID := fs.String("target", "bench", "Execution Target ID")
	key := fs.String("key", os.Getenv("YANSHI_KEY"), "业务线私钥；为空时不带令牌")
	success := fs.String("success-event", "execution_done", "成功标准为 execution_done 或 first_output_delivered")
	runTimeout := fs.Duration("run-timeout", 2*time.Minute, "单次执行的总等待上限，含 HTTP 提交")
	out := fs.String("out", "", "把结果写为 JSON")
	_ = fs.Parse(args)
	if *sessions <= 0 || *duration <= 0 || *warmup < 0 || *runTimeout <= 0 || *rate < 0 || math.IsNaN(*rate) || math.IsInf(*rate, 0) || *rate > 1e6 {
		return errors.New("invalid bench parameters")
	}
	var signing *auth.SigningKey
	if *key != "" {
		k, err := auth.LoadSigningKey(*key)
		if err != nil {
			return err
		}
		signing = k
	}
	urls := strings.Split(*servers, ",")
	for i := range urls {
		urls[i] = strings.TrimSpace(urls[i])
		parsed, err := url.Parse(urls[i])
		if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			return errors.New("servers must contain HTTP URLs")
		}
	}
	if *success != "execution_done" && *success != "first_output_delivered" {
		return errors.New("invalid -success-event")
	}
	rec := &benchRecorder{duration: *duration, firstOutput: *success == "first_output_delivered"}
	var followers sync.WaitGroup
	makeUser := func(i int) *benchUser {
		u := &benchUser{urls: urls, target: *targetID, timeout: *runTimeout, rec: rec,
			followers: &followers, businessLine: "bench", endUser: fmt.Sprintf("bench-%d", i)}
		if signing != nil {
			u.useSigningKey(signing)
		}
		u.cur.Store(int64(i))
		return u
	}
	total := *warmup + *duration
	if total <= 0 {
		return errors.New("bench duration overflow")
	}
	count := *sessions
	if *rate > 0 {
		planned := math.Ceil(total.Seconds() * *rate)
		if planned > 100000 {
			return errors.New("open arrival plan exceeds 100000 sessions; reduce rate or duration")
		}
		count = int(planned)
	}
	users := make([]*benchUser, count)
	streams, stopStreams := context.WithCancel(context.Background())
	defer stopStreams()
	var setup sync.WaitGroup
	jobs := make(chan int)
	for range min(count, 32) {
		setup.Go(func() {
			for i := range jobs {
				u := makeUser(i)
				u.prepare(streams)
				users[i] = u
			}
		})
	}
	for i := range count {
		jobs <- i
	}
	close(jobs)
	setup.Wait()

	start := time.Now()
	rec.start = start.Add(*warmup)
	end := start.Add(total)
	var work sync.WaitGroup
	if *rate > 0 {
		work.Go(func() { benchOpenArrivals(users, start, end, *rate, &work) })
	} else {
		for _, u := range users {
			work.Go(func() {
				for time.Now().Before(end) {
					u.runOne(time.Now())
					if u.setupErr != nil {
						time.Sleep(time.Second)
					}
				}
			})
		}
	}
	done := make(chan struct{})
	go func() { work.Wait(); close(done) }()
	progress := time.NewTicker(5 * time.Second)
	defer progress.Stop()
waiting:
	for {
		select {
		case <-progress.C:
			fmt.Fprintf(os.Stderr, "%5.0fs  %s\n", time.Since(start).Seconds(), rec.brief())
		case <-done:
			break waiting
		}
	}
	stopStreams()
	followers.Wait()
	res := rec.result(count, len(urls))
	res.Parameters = benchParameters{Servers: urls, Sessions: *sessions, Rate: *rate, Duration: duration.String(), Warmup: warmup.String(), RunTimeout: runTimeout.String(), Target: *targetID, Authenticated: signing != nil}
	b, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(b))
	if *out != "" {
		return os.WriteFile(*out, b, 0o600)
	}
	return nil
}

func benchOpenArrivals(users []*benchUser, start, end time.Time, rate float64, work *sync.WaitGroup) {
	for i, u := range users {
		due := start.Add(time.Duration(float64(i) / rate * float64(time.Second)))
		if !due.Before(end) {
			break
		}
		if delay := time.Until(due); delay > 0 {
			time.Sleep(delay)
		}
		work.Go(func() { u.runOne(due) })
	}
}

type benchUser struct {
	urls                  []string
	cur                   atomic.Int64
	target                string
	businessLine, endUser string
	token                 nodesdk.TokenSource
	timeout               time.Duration
	rec                   *benchRecorder
	sid                   string
	signals               chan benchSignal
	setupErr              error
	followers             *sync.WaitGroup
}

var benchClient = &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 1024, MaxConnsPerHost: 0}}

func (u *benchUser) base() string {
	return strings.TrimRight(u.urls[int(u.cur.Load())%len(u.urls)], "/")
}

func (u *benchUser) failover(from string) {
	if u.base() == from {
		u.cur.Add(1)
	}
}

func (u *benchUser) do(ctx context.Context, method, path string, body any, out any) error {
	for range len(u.urls) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		base := u.base()
		err := u.doAt(ctx, base, method, path, body, out)
		var op *net.OpError
		if !errors.As(err, &op) {
			return err
		}
		u.failover(base)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return errors.New("no API server reachable")
}

func (u *benchUser) doAt(ctx context.Context, base, method, path string, body any, out any) error {
	b, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, method, base+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if err := u.authorize(req); err != nil {
		return err
	}
	resp, err := benchClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return benchHTTPError(resp.StatusCode)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

func (u *benchUser) useSigningKey(key *auth.SigningKey) {
	u.businessLine = key.BusinessLine
	u.token = cli.Signer(key, "yanshi", u.endUser, time.Hour)
}

func (u *benchUser) authorize(req *http.Request) error {
	if u.token == nil {
		return nil
	}
	t, err := u.token(req.Context())
	if err == nil {
		req.Header.Set("Authorization", "Bearer "+t)
	}
	return err
}

func (u *benchUser) prepare(streams context.Context) {
	ctx, cancel := context.WithTimeout(streams, u.timeout)
	defer cancel()
	var created struct {
		SessionID string `json:"session_id"`
	}
	u.setupErr = u.do(ctx, http.MethodPost, "/v2/sessions", map[string]string{"target_id": u.target, "business_line": u.businessLine, "end_user": u.endUser}, &created)
	if u.setupErr != nil {
		return
	}
	if created.SessionID == "" {
		u.setupErr = errors.New("missing session_id")
		return
	}
	u.sid = created.SessionID
	u.signals = make(chan benchSignal, 256)
	ready := make(chan struct{}, 1)
	u.followers.Go(func() { u.follow(streams, u.sid, u.signals, ready) })
	select {
	case <-ready:
	case <-ctx.Done():
		u.setupErr = ctx.Err()
	}
}

func (u *benchUser) runOne(planned time.Time) {
	t0 := time.Now()
	run := benchRun{submitted: planned, lag: max(0, t0.Sub(planned))}
	if u.setupErr != nil {
		run.status = "setup_" + benchFailure(u.setupErr)
		u.rec.record(run)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), u.timeout)
	defer cancel()
	var sub struct {
		ExecID string `json:"exec_id"`
	}
	err := u.do(ctx, http.MethodPost, "/v2/sessions/"+u.sid+"/inputs", map[string]string{"text": "go"}, &sub)
	if err != nil {
		run.status, run.latency = benchFailure(err), time.Since(t0)
		u.rec.record(run)
		return
	}
	if sub.ExecID == "" {
		run.status, run.latency = "failed", time.Since(t0)
		u.rec.record(run)
		return
	}
	run.submitLatency = time.Since(t0)
	u.rec.wait(ctx, sub.ExecID, t0, run, u.signals)
}

func (u *benchUser) follow(ctx context.Context, sid string, out chan<- benchSignal, ready chan<- struct{}) {
	last := ""
	for ctx.Err() == nil {
		base := u.base()
		err := u.followOnce(ctx, base, sid, &last, out, ready)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			u.failover(base)
			u.rec.fail("stream", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func (u *benchUser) followOnce(ctx context.Context, base, sid string, last *string, out chan<- benchSignal, ready chan<- struct{}) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/v2/sessions/"+sid+"/stream", nil)
	if err != nil {
		return err
	}
	if *last != "" {
		req.Header.Set("Last-Event-ID", *last)
	}
	if err := u.authorize(req); err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return benchHTTPError(resp.StatusCode)
	}
	select {
	case ready <- struct{}{}:
	default:
	}
	send := func(signal benchSignal) {
		select {
		case out <- signal:
		case <-ctx.Done():
		}
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 8<<20)
	kind := ""
	for sc.Scan() {
		line := sc.Text()
		if id, ok := strings.CutPrefix(line, "id: "); ok {
			*last = id
		} else if k, ok := strings.CutPrefix(line, "event: "); ok {
			kind = k
		} else if data, ok := strings.CutPrefix(line, "data: "); ok {
			now := time.Now()
			switch kind {
			case "token_expired":
				return nil
			case "delta":
				var d struct {
					ExecID string `json:"exec_id"`
					Text   string `json:"text"`
				}
				if json.Unmarshal([]byte(data), &d) == nil && d.Text != "" {
					send(benchSignal{execID: d.ExecID, delta: true, at: now})
				}
			case "event":
				e := &v2.Event{}
				if protojson.Unmarshal([]byte(data), e) != nil {
					continue
				}
				switch p := e.GetPayload().(type) {
				case *v2.Event_OutputDelivered:
					if u.rec != nil && u.rec.firstOutput {
						send(benchSignal{execID: p.OutputDelivered.GetExecId(), status: "completed", at: now})
					}
				case *v2.Event_ProposalAccepted:
					switch p.ProposalAccepted.GetControlKind() {
					case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE:
						if u.rec != nil && u.rec.firstOutput {
							continue
						}
						send(benchSignal{execID: p.ProposalAccepted.GetExecId(), status: "completed", at: now})
					case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL:
						send(benchSignal{execID: p.ProposalAccepted.GetExecId(), status: "failed", at: now})
					}
				case *v2.Event_OutputBlocked:
					send(benchSignal{execID: p.OutputBlocked.GetExecId(), status: "failed", at: now})
				case *v2.Event_ExecutionInterrupted:
					send(benchSignal{execID: p.ExecutionInterrupted.GetExecId(), status: "interrupted", at: now})
				}
			}
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	return errors.New("stream closed")
}
