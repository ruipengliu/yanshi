package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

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

func (u *benchUser) useSigningKey(key *auth.SigningKey) {
	u.businessLine = key.BusinessLine
	u.token = cli.Signer(key, "yanshi", u.endUser, time.Hour)
}

func (u *benchUser) gateway(index int64) *kernel.Client {
	return &kernel.Client{BaseURL: u.urls[index%int64(len(u.urls))], TokenSource: u.token, HTTP: benchClient}
}

// 只有携带稳定请求标识的写入可以转移到下一节点。已知拒绝、超时或不完整的
// 成功证据必须原样计入本次计划请求，不能重试到成功为止。
func (u *benchUser) keyed(ctx context.Context, call func(*kernel.Client) error) (int, error) {
	index := u.cur.Load()
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return max(attempt-1, 0), err
		}
		err := call(u.gateway(index))
		var transport *kernel.TransportError
		var op *net.OpError
		dropped := errors.As(err, &transport) && (errors.As(err, &op) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF))
		if !dropped || ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) {
			return attempt, err
		}
		u.cur.CompareAndSwap(index, index+1)
		if attempt+1 == len(u.urls) {
			return attempt, err
		}
		index++
	}
}

func (u *benchUser) prepare(streams context.Context) {
	ctx, cancel := context.WithTimeout(streams, u.timeout)
	defer cancel()
	req := kernel.CreateSessionRequest{BusinessLine: u.businessLine, EndUser: u.endUser, TargetID: u.target, IdempotencyKey: nodesdk.NewInputID()}
	_, u.setupErr = u.keyed(ctx, func(c *kernel.Client) error {
		var err error
		u.sid, err = c.CreateSession(ctx, req)
		return err
	})
	if u.setupErr != nil {
		return
	}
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
	req := kernel.SubmitInputRequest{Text: "go", InputID: nodesdk.NewInputID()}
	var sub kernel.SubmitInputResponse
	retries, err := u.keyed(ctx, func(c *kernel.Client) error {
		var err error
		sub, err = c.SubmitInput(ctx, u.sid, req)
		return err
	})
	run.retries = retries
	if err != nil {
		run.status, run.latency = benchFailure(err), time.Since(t0)
		u.rec.record(run)
		return
	}
	run.duplicate = sub.Duplicate
	run.submitLatency = time.Since(t0)
	if sub.Steered {
		// 已有执行的回复无法证明本次输入已被消费。
		run.status, run.latency = "steered", run.submitLatency
		u.rec.record(run)
		return
	}
	u.rec.wait(ctx, sub.ExecID, t0, run, u.signals)
}

func (u *benchUser) follow(ctx context.Context, sid string, out chan<- benchSignal, ready chan<- struct{}) {
	if out != nil {
		defer close(out)
	}
	var last uint64
	for ctx.Err() == nil {
		index := u.cur.Load()
		err := u.followOnce(ctx, u.gateway(index), sid, &last, out, ready)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			u.rec.fail("stream", err)
			if errors.Is(err, kernel.ErrSessionDeleted) {
				return
			}
			u.cur.CompareAndSwap(index, index+1)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func (u *benchUser) followOnce(ctx context.Context, c *kernel.Client, sid string, last *uint64, out chan<- benchSignal, ready chan<- struct{}) error {
	send := func(signal benchSignal) error {
		select {
		case out <- signal:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	first := u.rec != nil && u.rec.firstOutput
	cursor, err := c.StreamSession(ctx, sid, *last, kernel.StreamHandler{
		Ready: func() {
			select {
			case ready <- struct{}{}:
			default:
			}
		},
		Event: func(e *v2.Event) error {
			if id, status := benchTerminal(e, first); status != "" {
				return send(benchSignal{execID: id, status: status, at: time.Now()})
			}
			return nil
		},
		Delta: func(d *v2.LiveDelta) error {
			if d.GetText() != "" {
				return send(benchSignal{execID: d.GetExecId(), delta: true, at: time.Now()})
			}
			return nil
		},
	})
	*last = cursor
	if errors.Is(err, kernel.ErrTokenExpired) {
		return nil
	}
	return err
}

func benchTerminal(e *v2.Event, firstOutput bool) (string, string) {
	switch p := e.GetPayload().(type) {
	case *v2.Event_OutputDelivered:
		if firstOutput {
			return p.OutputDelivered.GetExecId(), "completed"
		}
	case *v2.Event_ProposalAccepted:
		switch p.ProposalAccepted.GetControlKind() {
		case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE:
			if !firstOutput {
				return p.ProposalAccepted.GetExecId(), "completed"
			}
		case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL:
			return p.ProposalAccepted.GetExecId(), "failed"
		}
	case *v2.Event_OutputBlocked:
		return p.OutputBlocked.GetExecId(), "failed"
	case *v2.Event_ExecutionInterrupted:
		return p.ExecutionInterrupted.GetExecId(), "interrupted"
	}
	return "", ""
}
