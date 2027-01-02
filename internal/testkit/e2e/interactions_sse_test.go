package e2e

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

func TestSSEInteractionViewUsesCommittedEvents(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	gen := ids.Sequential("sse")
	stores := wiring.Memory(clk)
	sid, err := gen.Session("user")
	executionMust(t, err)
	core, interactionID := proposeInteraction(t, stores, sid, "", clk, gen)
	svc := core.Service
	st, err := svc.Load(ctx, sid)
	executionMust(t, err)
	after := st.Seq
	deadline := clk.Now().Add(time.Minute)
	payload, err := core.Artifacts.Put(ctx, sid, "private.json", "application/json", strings.NewReader(`{"private":true}`))
	executionMust(t, err)
	ref := artifact.URI(payload.ID)
	executionMust(t, svc.OpenInteraction(ctx, sid, service.InteractionOpenRequest{
		EffectID: interactionID, Version: 1, Kind: "private-kind", Deadline: deadline,
		ResponderScope: []string{"user"}, PayloadRef: ref,
	}))
	executionMust(t, svc.RespondInteraction(ctx, sid, service.InteractionResponse{
		EffectID: interactionID, Version: 1, Responder: "user", ResponseID: "private-receipt",
		ResponseSHA256: payload.SHA256, ResponseRef: ref,
	}))
	executionMust(t, svc.Close(ctx, sid, "user", "done"))
	log, err := stores.Log.Read(ctx, sid, after, 0)
	executionMust(t, err)
	var want []*v1.Event
	for _, e := range log {
		view := &v1.Event{Id: e.GetId(), Seq: e.GetSeq(), SessionId: sid, Time: e.GetTime()}
		switch {
		case e.GetEffectDispatched().GetInteraction() != nil:
			if e.GetEffectDispatched().GetInteraction().GetPayloadRef() != ref || e.GetEnvelope() == nil {
				t.Fatal("missing private fields on committed open")
			}
			view.Payload = &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
				EffectId: interactionID, Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
				Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{
					Version: 1, Deadline: timestamppb.New(deadline),
				}},
			}}
		case e.GetEffectEvidenceRecorded().GetKind() == v1.EffectKind_EFFECT_KIND_INTERACTION:
			if e.GetEffectEvidenceRecorded().GetEvidenceRef() != ref || e.GetEffectEvidenceRecorded().GetEvidenceSha256() == "" {
				t.Fatal("missing private fields on committed response")
			}
			view.Payload = &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId: interactionID, Kind: v1.EffectKind_EFFECT_KIND_INTERACTION, InteractionVersion: 1,
				OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
			}}
		default:
			continue
		}
		want = append(want, view)
	}
	if len(want) != 2 {
		t.Fatalf("expected real 46/47 events, got %v", want)
	}

	key, err := auth.GenerateDevKey("biz", "sse")
	executionMust(t, err)
	pub, err := key.Public()
	executionMust(t, err)
	verifier, err := auth.NewJWT("yanshi", clock.Real{}, pub)
	executionMust(t, err)
	owner, err := key.Sign("yanshi", "user", time.Minute, time.Now())
	executionMust(t, err)
	other, err := key.Sign("yanshi", "another-user", time.Minute, time.Now())
	executionMust(t, err)
	srv := httptest.NewServer((&httpapi.Server{Service: svc, Live: live.Discard{}, Auth: verifier}).Handler())
	defer srv.Close()

	for _, tc := range []struct {
		name, query, token string
		status             int
		want               []*v1.Event
	}{
		{"default", "", owner, http.StatusOK, nil},
		{"interactions.v1", "?event_view=interactions.v1", owner, http.StatusOK, want},
		{"unsupported", "?event_view=interactions.v2", owner, http.StatusBadRequest, nil},
		{"other session owner", "?event_view=interactions.v1", other, http.StatusNotFound, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/sessions/"+sid+"/stream"+tc.query, nil)
			executionMust(t, err)
			req.Header.Set("Authorization", "Bearer "+tc.token)
			req.Header.Set("Last-Event-ID", strconv.FormatUint(after, 10))
			resp, err := srv.Client().Do(req)
			executionMust(t, err)
			defer resp.Body.Close()
			if resp.StatusCode != tc.status {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.status)
			}
			if tc.status != http.StatusOK {
				return
			}
			got := scanInteractionSSE(t, resp)
			if len(got) != len(tc.want) {
				t.Fatalf("interaction events = %v, want %v", got, tc.want)
			}
			for i, e := range got {
				if !proto.Equal(e, tc.want[i]) {
					t.Fatalf("event %d = %v, want %v", i, e, tc.want[i])
				}
			}
		})
	}
}

func scanInteractionSSE(t *testing.T, resp *http.Response) []*v1.Event {
	t.Helper()
	var got []*v1.Event
	var id string
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if value, ok := strings.CutPrefix(sc.Text(), "id: "); ok {
			id = value
		}
		raw, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok {
			continue
		}
		e := &v1.Event{}
		executionMust(t, protojson.Unmarshal([]byte(raw), e))
		if id != fmt.Sprint(e.GetSeq()) {
			t.Fatalf("SSE cursor %q differs from event seq %d", id, e.GetSeq())
		}
		if e.GetSessionClosed() != nil {
			return got
		}
		if e.GetEffectDispatched().GetInteraction() != nil || e.GetEffectEvidenceRecorded().GetKind() == v1.EffectKind_EFFECT_KIND_INTERACTION {
			got = append(got, e)
		}
	}
	t.Fatalf("no final SessionClosed in stream: %v", sc.Err())
	return nil
}
