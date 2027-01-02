package kernel_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

func TestControlContract(t *testing.T) {
	data, err := os.ReadFile("../../../testdata/control/contract.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixtures map[string]json.RawMessage
	if err := json.Unmarshal(data, &fixtures); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		key := map[string]string{
			"/v1/sessions/s1":                           "session",
			"/v1/sessions/s1/events":                    "events",
			"/v1/targets":                               "targets",
			"/v1/sessions/s1/inputs?input_id=i1":        "hit",
			"/v1/sessions/s1/inputs?input_id=missing":   "miss",
			"/v1/sessions/s1/inputs?input_id=duplicate": "error",
		}[r.URL.RequestURI()]
		if key == "error" {
			w.WriteHeader(http.StatusConflict)
		}
		_, _ = w.Write(fixtures[key])
	}))
	defer srv.Close()
	c := kernel.Client{BaseURL: srv.URL, HTTP: srv.Client()}
	const seq = 9007199254740993
	s, err := c.GetSession(t.Context(), "s1")
	if err != nil || s.Seq != seq || s.Parent != nil || len(s.Executions) != 1 {
		t.Fatalf("session: %v", err)
	}
	e := s.Executions[0]
	if e.ExecEpoch != math.MaxUint64 || e.StateRev != seq-1 || len(e.WaitingAll) != 2 || e.WaitingAll[1].EffectID != "b" {
		t.Fatal("execution projection")
	}
	targets, err := c.ListTargets(t.Context(), "")
	if err != nil || len(targets) != 1 || targets[0].MaxRevisions != math.MaxUint64 {
		t.Fatalf("targets: %v", err)
	}
	page, err := c.ListEvents(t.Context(), "s1", kernel.ListEventsOptions{})
	if err != nil || page.NextAfter != seq || len(page.Events) != 1 || page.Events[0].GetSeq() != seq || !slices.Equal(page.SupersededExecs, []string{"e0", "e2"}) {
		t.Fatalf("events: %v", err)
	}
	miss, err := c.GetInputStatus(t.Context(), "s1", "missing")
	if err != nil || miss.GetFound() || miss.GetAsOfSeq() != seq || miss.Effects != nil {
		t.Fatalf("miss: %v", err)
	}
	hit, err := c.InputStatus(t.Context(), "s1", "i1")
	if err != nil || !hit.GetFound() || hit.GetAsOfSeq() != seq || hit.GetAcceptedSeq() != seq-1 || hit.GetExecEpoch() != math.MaxUint64 ||
		hit.GetEffects().GetDispatchedPending() != 1 || hit.GetEffects().ConflictedReview == nil || hit.GetEffects().GetConflictedReview() != 0 {
		t.Fatalf("hit: %v", err)
	}
	since := hit.GetSinceAcceptance()
	if since.GetAttemptsWithoutPriorSuspend() != 2 || since.GetEffects() == nil || since.GetEffects().GetDispatchedPending() != 0 ||
		since.GetEffects().ConflictedReview == nil || since.GetEffects().GetConflictedReview() != 0 {
		t.Fatal("lost evidence since steering")
	}
	_, err = c.GetInputStatus(t.Context(), "s1", "duplicate")
	if !kernel.IsStatus(fmt.Errorf("wrapped: %w", err), "conflict", "input_accepted_more_than_once") || !kernel.IsStatus(err, "conflict", "") || kernel.IsStatus(err, "conflict", "wrong") || kernel.IsStatus(err, "", "") {
		t.Fatal("unexpected status match")
	}
	var status *kernel.StatusError
	if !errors.As(err, &status) || status.Status != 409 || status.Code != "conflict" || status.Reason != "input_accepted_more_than_once" || strings.Contains(err.Error(), "Message text") {
		t.Fatalf("classification: %v", err)
	}
}

func TestKeyedTextAndInputEvidence(t *testing.T) {
	key := kernel.NewInputID()
	if !strings.HasPrefix(key, "in_") || key == kernel.NewInputID() {
		t.Fatal("input id")
	}
	data, err := os.ReadFile("../../../testdata/control/contract.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixtures map[string]json.RawMessage
	if err := json.Unmarshal(data, &fixtures); err != nil {
		t.Fatal(err)
	}
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			var body struct {
				InputID string `json:"inputId"`
				Text    string `json:"text"`
			}
			if json.NewDecoder(r.Body).Decode(&body) != nil || body.InputID != key || body.Text != "hello" {
				t.Error("wrong retry payload")
			}
			calls++
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprintf(w, `{"execId":"e1","steered":false,"duplicate":%t}`, calls > 1)
			return
		}
		switch r.URL.Query().Get("input_id") {
		case "i1":
			_, _ = w.Write([]byte(strings.Replace(string(fixtures["hit"]), `"attemptsWithoutPriorSuspend": 2,`, "", 1)))
			return
		case "missing_conflicted":
			raw := strings.Replace(string(fixtures["hit"]), `"inputId": "i1"`, `"inputId": "missing_conflicted"`, 1)
			raw = strings.Replace(raw, `"conflictedReview": 0,`, "", 1)
			_, _ = w.Write([]byte(raw))
			return
		}
		_, _ = w.Write(fixtures["hit"])
	}))
	defer srv.Close()
	c := kernel.Client{BaseURL: srv.URL}
	for _, duplicate := range []bool{false, true} {
		got, err := c.SubmitTextWithID(t.Context(), "s1", "hello", key)
		if err != nil || got.Duplicate != duplicate || got.ExecID != "e1" {
			t.Fatal("unexpected receipt", err)
		}
	}
	if _, err := c.SubmitTextWithID(t.Context(), "s1", "hello", ""); !errors.Is(err, kernel.ErrInvalidRequest) {
		t.Fatal("empty input id")
	}
	if _, err := c.InputStatus(t.Context(), "s1", "i1"); !errors.Is(err, kernel.ErrInvalidResponse) {
		t.Fatal("incomplete nested evidence accepted")
	}
	if _, err := c.InputStatus(t.Context(), "s1", "missing_conflicted"); !errors.Is(err, kernel.ErrInvalidResponse) {
		t.Fatal("missing conflictedReview accepted")
	}
	if _, err := c.InputStatus(t.Context(), "s1", "different"); !errors.Is(err, kernel.ErrInvalidResponse) {
		t.Fatal("wrong key accepted")
	}
}

func TestUnauthorizedStatusClassification(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"invalid token","code":"unauthenticated"}`))
	}))
	defer srv.Close()

	c := kernel.Client{BaseURL: srv.URL, Token: "bad", HTTP: srv.Client()}
	_, err := c.GetSession(t.Context(), "s1")
	if !kernel.IsStatus(err, "unauthenticated", "") {
		t.Fatalf("expected IsStatus(err, unauthenticated, \"\") == true, got err=%v", err)
	}
	var status *kernel.StatusError
	if !errors.As(err, &status) || status.Status != http.StatusUnauthorized || status.Code != "unauthenticated" || strings.Contains(err.Error(), "invalid token") {
		t.Fatalf("unexpected status error: %+v (%v)", status, err)
	}
}
