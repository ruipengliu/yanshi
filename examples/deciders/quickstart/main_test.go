package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

func TestQuickstartDeciderAndCallPrepare(t *testing.T) {
	srv := httptest.NewServer(buildHandler())
	defer srv.Close()

	decReq, _ := protojson.Marshal(&v1.DecideRequest{
		SessionId:    "s1",
		ExecId:       "e1",
		BizVersion:   "1",
		ExecEpoch:    1,
		FactsThrough: 1,
		NewFacts: []*v1.Event{{
			SessionId: "s1",
			Seq:       1,
			Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{
				RunId: "e1",
				Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "ping"}}}},
			}},
		}},
	})
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/decide", bytes.NewReader(decReq))
	req.Header.Set("Content-Type", kernel.ContentTypeJSON)
	req.Header.Set("Accept", kernel.ContentTypeNDJSON)
	resp, err := srv.Client().Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("decide failed: %v %v", resp, err)
	}
	buf := new(bytes.Buffer)
	_, _ = buf.ReadFrom(resp.Body)
	_ = resp.Body.Close()
	if !strings.Contains(buf.String(), "Echo from external business decider: ping") || !strings.Contains(buf.String(), `"proposal"`) {
		t.Fatalf("unexpected ndjson body: %s", buf.String())
	}

	callReq, _ := protojson.Marshal(&v2.PrepareCallRequest{
		SessionId:             "s1",
		BusinessLine:          "demo",
		AllowedRealtimeModels: []string{"mock/realtime"},
	})
	cResp, err := http.Post(srv.URL+"/v2/call/prepare", kernel.ContentTypeJSON, bytes.NewReader(callReq))
	if err != nil || cResp.StatusCode != http.StatusOK {
		t.Fatalf("prepare call failed: %v %v", cResp, err)
	}
	cBuf := new(bytes.Buffer)
	_, _ = cBuf.ReadFrom(cResp.Body)
	_ = cResp.Body.Close()
	parsed, err := v2.DecodePrepareCallResponseJSON(cBuf.Bytes())
	if err != nil || parsed.GetModel() != "mock/realtime" {
		t.Fatalf("unexpected call prepare response: %+v err=%v", parsed, err)
	}
}
