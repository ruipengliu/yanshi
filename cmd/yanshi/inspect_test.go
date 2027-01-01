package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
)

func TestInspectAuditPagination(t *testing.T) {
	for _, mode := range []string{"ok", "gap", "stuck", "public", "truncated", "watermark"} {
		t.Run(mode, func(t *testing.T) {
			sid := feed.AuditID("sid")
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				if q.Get("event_view") != "audit.v1" || r.Header.Get("Authorization") != "Bearer service" {
					t.Error("missing audit credentials")
				}
				if q.Get("after") == "0" {
					if mode == "public" {
						fmt.Fprint(w, `{"events":[]}`)
						return
					}
					next := 1
					if mode == "truncated" {
						next = 0
					}
					if mode == "stuck" {
						next = 2
					}
					fmt.Fprintf(w, `{"events":[{"sessionId":%q,"seq":"1","proposalAccepted":{"execId":"x","proposalId":"private","effectIds":["effect"]}}],"auditThrough":"4","nextAfter":"%d"}`, sid, next)
					return
				}
				if q.Get("after") != "1" || q.Get("audit_through") != "4" {
					t.Error("cursor or watermark lost")
				}
				seq, through := 2, 4
				if mode == "gap" {
					seq = 3
				}
				if mode == "watermark" {
					through = 5
				}
				fmt.Fprintf(w, `{"events":[{"sessionId":%q,"seq":"%d","effectDispatched":{"effectId":"effect","deliveryNo":"2"}},{"sessionId":%q,"seq":"3","effectCancelRequested":{"effectId":"effect","reason":"private"}},{"sessionId":%q,"seq":"4","effectEvidenceRecorded":{"effectId":"effect","outcomeKnowledge":"OUTCOME_KNOWLEDGE_UNKNOWN"}}],"auditThrough":"%d"}`, sid, seq, sid, sid, through)
			}))
			defer srv.Close()
			events, err := fetchSessionEvents(t.Context(), srv.URL, "sid", "", "", "service", time.Second*5)
			if mode != "ok" {
				if err == nil || len(events) > 0 {
					t.Fatal("accepted invalid audit page")
				}
				return
			}
			if err != nil || len(events) != 4 {
				t.Fatalf("audit: %v", err)
			}
			report := cli.BuildSessionReport(events)
			report.EvidenceScope = "audit.v1_contiguous"
			var tree, raw bytes.Buffer
			if writeInspect(&tree, report, false) != nil || writeInspect(&raw, report, true) != nil {
				t.Fatal("render failed")
			}
			if !json.Valid(raw.Bytes()) || !strings.Contains(raw.String(), sid) || strings.Contains(tree.String(), sid) || strings.Contains(tree.String()+raw.String(), "private") {
				t.Fatal("invalid audit representation")
			}
			for _, label := range []string{"audit.v1_contiguous", "through seq=4", "Dispatch #2", "Cancellation requested", "Outcome UNKNOWN"} {
				if !strings.Contains(tree.String(), label) {
					t.Fatalf("missing %q", label)
				}
			}
			eff := report.Executions[0].Proposals[0].Effects[0]
			if eff.Deliveries != 2 || eff.CancelDisposition != "CANCEL_REQUESTED" || eff.Outcome != "UNKNOWN" {
				t.Fatal("lost second-page evidence")
			}
		})
	}
}
