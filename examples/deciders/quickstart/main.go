// Command quickstart 演示外部业务如何在零内核内部包依赖下，
// 仅使用公开 github.com/ruipengliu/yanshi/api 与 sdk/go/kernel 接入独立 yanshi-kernel。
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

func buildHandler() http.Handler {
	mux := http.NewServeMux()
	decider := kernel.DeciderHandler{
		Decide: func(_ context.Context, req *v1.DecideRequest, draft kernel.DraftWriter) (*v1.Proposal, error) {
			userText := latestUserText(req.GetNewFacts())
			reply := "Echo from external business decider: " + userText
			if userText == "" {
				reply = "Ready for your request."
			}
			for _, part := range strings.SplitAfter(reply, " ") {
				if err := draft.SendDelta(part, ""); err != nil {
					return nil, err
				}
			}
			intent, err := kernel.NewOutputIntent("out_"+req.GetExecId(), "end_user", reply, reply)
			if err != nil {
				return nil, err
			}
			return &v1.Proposal{
				ProposalId:       fmt.Sprintf("prop_%s_%d", req.GetExecId(), req.GetStateRev()),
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
	mux.Handle("/negotiate", decider)
	mux.Handle("/decide", decider)
	mux.Handle("/v2/call/prepare", kernel.CallPrepareHandler(func(_ context.Context, req *v2.PrepareCallRequest) (*v2.PrepareCallResponse, error) {
		model := ""
		if len(req.GetAllowedRealtimeModels()) > 0 {
			model = req.GetAllowedRealtimeModels()[0]
		}
		return &v2.PrepareCallResponse{
			Model:        model,
			Voice:        "default",
			Instructions: "You are a concise assistant served by an external business process.",
		}, nil
	}))
	return mux
}

func latestUserText(events []*v1.Event) string {
	for i := len(events) - 1; i >= 0; i-- {
		if run := events[i].GetRunRequested(); run != nil {
			var parts []string
			for _, b := range run.GetInput() {
				if t := b.GetText().GetText(); t != "" {
					parts = append(parts, t)
				}
			}
			if len(parts) > 0 {
				return strings.Join(parts, "\n")
			}
		}
	}
	return ""
}

func main() {
	addr := flag.String("addr", "127.0.0.1:9090", "listen address")
	flag.Parse()
	srv := &http.Server{Addr: *addr, Handler: buildHandler(), ReadHeaderTimeout: 10 * time.Second}
	log.Printf("quickstart external decider listening on %s", *addr)
	log.Fatal(srv.ListenAndServe())
}
