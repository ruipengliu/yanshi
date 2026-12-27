package decider_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

type handlerTransport struct{ handler http.Handler }

func (t handlerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	t.handler.ServeHTTP(w, r)
	return w.Result(), nil
}

func TestDeciderNegotiationAndStrictProposal(t *testing.T) {
	profile := decider.StandardProfile(decider.TierL0Mediated)
	mux := http.NewServeMux()
	mux.Handle("/negotiate", profile.HTTPHandler())
	mux.Handle("/decide", orchestrator.HTTPHandler(orchestrator.DecideFunc(func(_ context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
		return &v2.Proposal{
			ProposalId: "p1", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(), ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq: req.GetFactsThrough(), Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}, OptionalMeta: map[string]string{"future": "ok"},
		}, nil
	}), nil))
	var audit decider.Audit
	c := decider.Client{
		URL:     "http://decider.test",
		HTTP:    &http.Client{Transport: handlerTransport{mux}},
		Profile: profile,
		Audit:   func(_ context.Context, a decider.Audit) { audit = a },
	}
	c.Profile.Required = []string{decider.StrictProposalJSON}
	req := &v2.DecideRequest{SessionId: "s", ExecId: "e", BizVersion: "b", ExecEpoch: 1}
	p, err := c.HandleDecide(t.Context(), req)
	if err != nil || p.GetOptionalMeta()["future"] != "ok" || audit.UnmanagedSideEffectsPossible || audit.ExecID != "e" {
		t.Fatalf("decision = %v, audit = %+v, err = %v", p, audit, err)
	}

	bad := c
	bad.HTTP = &http.Client{Transport: handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/negotiate" {
			profile.HTTPHandler().ServeHTTP(w, r)
			return
		}
		_, _ = w.Write([]byte(`{"proposalId":"p","execId":"e","execEpoch":"1","barrier":"COMMIT_BARRIER_STATE_ONLY","control":{"kind":"EXECUTION_CONTROL_KIND_DONE"},"future":true}`))
	})}}
	var contract *v2.ContractDecodeError
	if _, err := bad.HandleDecide(t.Context(), req); !errors.As(err, &contract) {
		t.Fatalf("expected ContractDecodeError on unknown proposal field, got %v", err)
	}
}

func TestDeciderNDJSONStreaming(t *testing.T) {
	profile := decider.StandardProfile(decider.TierL0Mediated)
	req := &v2.DecideRequest{SessionId: "s", ExecId: "e", BizVersion: "b", ExecEpoch: 1}

	newClient := func(ndjsonBody string) decider.Client {
		return decider.Client{
			URL: "http://decider.test",
			HTTP: &http.Client{Transport: handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/negotiate" {
					profile.HTTPHandler().ServeHTTP(w, r)
					return
				}
				w.Header().Set("Content-Type", decider.ContentTypeNDJSON)
				_, _ = w.Write([]byte(ndjsonBody))
			})}},
			Profile: profile,
		}
	}

	proposal := `{"proposal":{"proposalId":"p1","execId":"e","execEpoch":"1","barrier":"COMMIT_BARRIER_STATE_ONLY","control":{"kind":"EXECUTION_CONTROL_KIND_DONE"}}}` + "\n"
	valid := `{"delta":{"reasoning":"thinking..."}}` + "\n" +
		`{"delta":{"text":"hello "}}` + "\n" +
		`{"delta":{"text":"world"}}` + "\n" + proposal

	var deltas []decider.DraftDelta
	p, err := newClient(valid).HandleDecideStream(t.Context(), req, func(d decider.DraftDelta) {
		deltas = append(deltas, d)
	})
	if err != nil {
		t.Fatalf("HandleDecideStream failed: %v", err)
	}
	if p.GetProposalId() != "p1" {
		t.Fatalf("unexpected proposal id: %q", p.GetProposalId())
	}
	if len(deltas) != 3 || deltas[0].Reasoning != "thinking..." || deltas[1].Text != "hello " || deltas[2].Text != "world" {
		t.Fatalf("unexpected deltas: %+v", deltas)
	}

	for name, body := range map[string]string{
		"trailing_after_proposal": valid + `{"delta":{"text":"late"}}` + "\n",
		"duplicate_outer_key":     `{"delta":{},"delta":{"text":"hi"}}` + "\n" + proposal,
		"duplicate_delta_key":     `{"delta":{"text":"hi","text":"bye"}}` + "\n" + proposal,
		"unknown_line_kind":       `{"bogus":{}}` + "\n" + proposal,
		"unknown_outer_field":     `{"delta":{},"extra":1}` + "\n" + proposal,
		"unknown_delta_field":     `{"delta":{"text":"hi","extra":1}}` + "\n" + proposal,
		"unknown_proposal_field":  strings.Replace(proposal, `"proposalId"`, `"extra":1,"proposalId"`, 1),
		"missing_proposal":        `{"delta":{"text":"only delta"}}` + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := newClient(body).HandleDecideStream(t.Context(), req, func(decider.DraftDelta) {}); !errors.Is(err, decider.ErrInvalidProposal) {
				t.Fatalf("expected ErrInvalidProposal for %s, got %v", name, err)
			}
		})
	}
}

func TestDeciderNegotiationCache(t *testing.T) {
	now := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	restore := decider.SetNegotiateNowForTest(func() time.Time { return now })
	defer restore()

	profile := decider.StandardProfile(decider.TierL0Mediated)
	var negCalls, decideCalls, auditCalls atomic.Int32
	var return422 atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("/negotiate", func(w http.ResponseWriter, r *http.Request) {
		negCalls.Add(1)
		profile.HTTPHandler().ServeHTTP(w, r)
	})
	mux.HandleFunc("/decide", func(w http.ResponseWriter, r *http.Request) {
		decideCalls.Add(1)
		if return422.Load() {
			w.WriteHeader(http.StatusUnprocessableEntity)
			return
		}
		orchestrator.HTTPHandler(orchestrator.DecideFunc(func(_ context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
			return &v2.Proposal{
				ProposalId: "p1", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(), ExpectedStateRev: req.GetStateRev(),
				ConsumedSeq: req.GetFactsThrough(), Barrier: v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
				Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
			}, nil
		}), nil).ServeHTTP(w, r)
	})

	c := decider.Client{
		URL:     "http://decider-cache.test",
		HTTP:    &http.Client{Transport: handlerTransport{mux}},
		Profile: profile,
		Audit: func(_ context.Context, a decider.Audit) {
			if a.GuaranteeTier == decider.TierL0Mediated {
				auditCalls.Add(1)
			}
		},
	}
	req := &v2.DecideRequest{SessionId: "s", ExecId: "e", BizVersion: "b", ExecEpoch: 1}
	for range 20 {
		if _, err := c.HandleDecide(t.Context(), req); err != nil {
			t.Fatalf("HandleDecide failed: %v", err)
		}
	}
	if negCalls.Load() != 1 || decideCalls.Load() != 20 || auditCalls.Load() != 20 {
		t.Fatalf("got negotiate=%d decide=%d audit=%d, want 1/20/20", negCalls.Load(), decideCalls.Load(), auditCalls.Load())
	}

	// /decide 返回 422 应使协商缓存失效，下一次调用重新执行 /negotiate。
	return422.Store(true)
	var statusErr *decider.StatusError
	if _, err := c.HandleDecide(t.Context(), req); !errors.As(err, &statusErr) || statusErr.Status != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 StatusError, got %v", err)
	}
	return422.Store(false)
	if _, err := c.HandleDecide(t.Context(), req); err != nil {
		t.Fatalf("HandleDecide after 422 failed: %v", err)
	}
	if negCalls.Load() != 2 {
		t.Fatalf("expected negotiate=2 after 422 invalidation, got %d", negCalls.Load())
	}

	// TTL 过期后应重新协商。
	now = now.Add(5*time.Minute + time.Second)
	if _, err := c.HandleDecide(t.Context(), req); err != nil {
		t.Fatalf("HandleDecide after TTL failed: %v", err)
	}
	if negCalls.Load() != 3 {
		t.Fatalf("expected negotiate=3 after TTL expiry, got %d", negCalls.Load())
	}
}

func TestOversizedDecideRequestNeverSent(t *testing.T) {
	profile := decider.StandardProfile(decider.TierL0Mediated)
	mux := http.NewServeMux()
	mux.Handle("/negotiate", profile.HTTPHandler())
	mux.HandleFunc("/decide", func(http.ResponseWriter, *http.Request) { t.Error("oversized request sent") })
	c := decider.Client{URL: "http://decider.test", HTTP: &http.Client{Transport: handlerTransport{mux}}, Profile: profile}
	// 原始字符串低于上限，JSON 转义后超过上限。
	req := &v2.DecideRequest{SessionId: "s", ExecId: "e", BizVersion: "b", ExecEpoch: 1, OptionalMeta: map[string]string{"escaped": strings.Repeat("\n", orchestrator.MaxHTTPBody/2)}}
	if _, err := c.HandleDecide(t.Context(), req); !errors.Is(err, decider.ErrRequestTooLarge) {
		t.Fatalf("size check: %v", err)
	}
}
