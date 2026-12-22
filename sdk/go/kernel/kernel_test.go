package kernel_test

import (
	"bufio"
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

func TestDeciderHandlerStreamingAndJSON(t *testing.T) {
	h := kernel.DeciderHandler{
		Decide: func(_ context.Context, req *v1.DecideRequest, draft kernel.DraftWriter) (*v1.Proposal, error) {
			if err := draft.SendDelta("hello ", "step1"); err != nil {
				return nil, err
			}
			if err := draft.SendDelta("world", ""); err != nil {
				return nil, err
			}
			intent, err := kernel.NewOutputIntent("o1", "end_user", "hello world", "hello world")
			if err != nil {
				return nil, err
			}
			return &v1.Proposal{
				ProposalId:       "p1",
				ExecId:           req.GetExecId(),
				ExecEpoch:        req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(),
				ConsumedSeq:      req.GetFactsThrough(),
				Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Intents:          []*v1.EffectIntent{intent},
				Control:          &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
			}, nil
		},
	}.Handler()
	srv := httptest.NewServer(h)
	defer srv.Close()

	// Negotiate
	negBody, _ := protojson.Marshal(&v1.NegotiateRequest{ProtocolMajor: 2, ProtocolMinor: 0, GuaranteeTier: "l0_mediated"})
	resp, err := http.Post(srv.URL+"/negotiate", kernel.ContentTypeJSON, bytes.NewReader(negBody))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("negotiate failed: %v %v", resp, err)
	}
	_ = resp.Body.Close()

	// NDJSON Decide
	decBody, _ := protojson.Marshal(&v1.DecideRequest{SessionId: "s1", ExecId: "e1", BizVersion: "1", ExecEpoch: 1})
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/decide", bytes.NewReader(decBody))
	req.Header.Set("Content-Type", kernel.ContentTypeJSON)
	req.Header.Set("Accept", kernel.ContentTypeNDJSON)
	resp, err = srv.Client().Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("decide ndjson failed: %v %v", resp, err)
	}
	defer resp.Body.Close()
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), kernel.ContentTypeNDJSON) {
		t.Fatalf("expected ndjson content-type, got %q", resp.Header.Get("Content-Type"))
	}
	var lines []string
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}
	if len(lines) != 3 || !strings.Contains(lines[0], `"delta"`) || !strings.Contains(lines[2], `"proposal"`) {
		t.Fatalf("unexpected ndjson lines: %+v", lines)
	}
}

func TestCallPrepareHandler(t *testing.T) {
	srv := httptest.NewServer(kernel.CallPrepareHandler(func(_ context.Context, req *v2.PrepareCallRequest) (*v2.PrepareCallResponse, error) {
		return &v2.PrepareCallResponse{
			Model:        req.GetAllowedRealtimeModels()[0],
			Voice:        "bright",
			Instructions: "Help the caller.",
		}, nil
	}))
	defer srv.Close()

	body, _ := protojson.Marshal(&v2.PrepareCallRequest{
		SessionId:             "s1",
		BusinessLine:          "demo",
		AllowedRealtimeModels: []string{"volc/rt-1"},
	})
	resp, err := http.Post(srv.URL, kernel.ContentTypeJSON, bytes.NewReader(body))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("prepare call failed: %v %v", resp, err)
	}
	defer resp.Body.Close()
	raw := make([]byte, 4096)
	n, _ := resp.Body.Read(raw)
	out, err := v2.DecodePrepareCallResponseJSON(raw[:n])
	if err != nil || out.GetModel() != "volc/rt-1" || out.GetVoice() != "bright" {
		t.Fatalf("unexpected response: %+v err=%v", out, err)
	}
}
