package kernel_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

const frame42 = "id: 42\nevent: event\ndata: " + `{"sessionId":"s","seq":"42","effectDispatched":{"effectId":"eff-1","kind":"EFFECT_KIND_OUTPUT","output":{"execId":"e"}}}` + "\n\n"

func TestSessionStreamCommitsOnlyCompleteFrames(t *testing.T) {
	refused := errors.New("handler refused delivery")
	for _, tc := range []struct {
		name, body string
		err        error
		deliver    int
		last       uint64
	}{
		{"EOF", frame42, io.ErrUnexpectedEOF, 1, 42},
		{"crlf_missing_last_lf", strings.TrimSuffix(strings.ReplaceAll(frame42, "\n", "\r\n"), "\n"), io.ErrUnexpectedEOF, 0, 41},
		{"id_only", "id: 42\n", io.ErrUnexpectedEOF, 0, 41},
		{"missing_delimiter", strings.TrimSuffix(frame42, "\n"), io.ErrUnexpectedEOF, 0, 41},
		{"invalid_json", "id: 42\nevent: event\ndata: secret-marker\n\n", kernel.ErrInvalidResponse, 0, 41},
		{"unknown_payload", "id: 42\nevent: event\ndata: {}\n\n", kernel.ErrInvalidResponse, 0, 41},
		{"duplicate", frame42 + frame42, kernel.ErrInvalidResponse, 1, 42},
		{"wrong_session", strings.Replace(frame42, `"s"`, `"other"`, 1), kernel.ErrInvalidResponse, 0, 41},
		{"wrong_seq", strings.Replace(frame42, "id: 42", "id: 44", 1), kernel.ErrInvalidResponse, 0, 41},
		{"missing_id", strings.TrimPrefix(frame42, "id: 42\n"), kernel.ErrInvalidResponse, 0, 41},
		{"invalid_id", strings.Replace(frame42, "id: 42", "id: secret-marker", 1), kernel.ErrInvalidResponse, 0, 41},
		{"failed_handler", frame42, refused, 1, 41},
		{"token_expired", frame42 + "event: token_expired\ndata: {}\n\n", kernel.ErrTokenExpired, 1, 42},
		{"session_deleted", "event: session_deleted\ndata: {}\n\n", kernel.ErrSessionDeleted, 0, 41},
		{"oversized_multiline", "event: event\nid: 42\n" + strings.Repeat("data: "+strings.Repeat("x", 1024)+"\n", kernel.MaxBodyBytes/1024+1) + "\n", kernel.ErrInvalidResponse, 0, 41},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Last-Event-ID") != "41" || r.Header.Get("Authorization") != "Bearer current" || r.URL.Path != "/v1/sessions/s/stream" {
					t.Error("wrong resume request")
				}
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()
			c := kernel.Client{BaseURL: srv.URL, TokenSource: func(context.Context) (string, error) { return "current", nil }}
			count := 0
			last, err := c.StreamSession(t.Context(), "s", 41, kernel.StreamHandler{Event: func(e *v1.Event) error {
				count++
				if e.GetSeq() != 42 || e.GetEffectDispatched().GetOutput().GetExecId() != "e" {
					t.Errorf("invalid event")
				}
				if errors.Is(tc.err, refused) {
					return refused
				}
				return nil
			}})
			if last != tc.last || !errors.Is(err, tc.err) || count != tc.deliver || strings.Contains(fmt.Sprint(err), "secret-marker") {
				t.Fatalf("last=%d count=%d err=%v", last, count, err)
			}
		})
	}
}

func TestSessionStreamControlFramesDoNotAdvanceCursor(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, ": ping\r\n\r\nevent: delta\r\ndata: {\"session_id\":\"s\",\"exec_id\":\"e\",\"stream_id\":\"d\",\"text\":\"hi\"}\r\n\r\n"+
			"event: stream_cancelled\ndata: {\"streamId\":\"d\",\"cancelId\":\"c\",\"generation\":\"1\"}\n\n"+
			"event: token_expired\ndata: {}\n\n")
	}))
	defer srv.Close()
	c := kernel.Client{BaseURL: srv.URL}
	var order string
	last, err := c.StreamSession(t.Context(), "s", 41, kernel.StreamHandler{
		Ready:     func() { order += "ready" },
		Event:     func(*v1.Event) error { t.Fatal("unexpected event"); return nil },
		Delta:     func(d *v1.LiveDelta) error { order += d.GetText(); return nil },
		Cancelled: func(m *v1.StreamCancelled) error { order += m.GetCancelId(); return nil },
	})
	if !errors.Is(err, kernel.ErrTokenExpired) || last != 41 || order != "readyhic" {
		t.Fatalf("cursor=%d callbacks=%q err=%v", last, order, err)
	}
}

func TestSessionStreamRejectsWrongTransport(t *testing.T) {
	for _, status := range []int{200, 202, 204, 403, 503} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = io.WriteString(w, "secret-marker")
		}))
		c := kernel.Client{BaseURL: srv.URL}
		last, err := c.StreamSession(t.Context(), "s", 8, kernel.StreamHandler{
			Ready: func() { t.Fatal("not an SSE stream") },
			Event: func(*v1.Event) error { t.Fatal("unexpected event"); return nil },
		})
		srv.Close()
		if last != 8 || err == nil || strings.Contains(err.Error(), "secret-marker") {
			t.Errorf("cursor=%d err=%v", last, err)
		}
		var rejection *kernel.StatusError
		if status >= 400 && (!errors.As(err, &rejection) || rejection.Status != status) {
			t.Errorf("expected status %d, got %v", status, err)
		}
	}
}

func TestSessionStreamFraming(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		valid      bool
	}{
		{"crlf_multiline", "event:event\r\ndata:{\"sessionId\":\"s\",\r\ndata:\"seq\":\"42\",\"sessionCreated\":{}}\r\nid:42\r\n\r\n", true},
		{"duplicate_id", "id: 41\n" + frame42, false},
		{"duplicate_event", "event: delta\n" + frame42, false},
		{"unknown_control", "event: other\ndata: {}\n\n", false},
		{"id_on_delta", "id: 42\nevent: delta\ndata: {\"session_id\":\"s\",\"exec_id\":\"e\"}\n\n", false},
		{"wrong_delta_owner", "event: delta\ndata: {\"session_id\":\"other\",\"exec_id\":\"e\"}\n\n", false},
		{"empty_cancel", "event: stream_cancelled\ndata: {}\n\n", false},
		{"incomplete_control", "event: token_expired\n\n", false},
		{"invalid_control", "event: session_deleted\ndata: !\n\n", false},
		{"oversized_line", "data:" + strings.Repeat("x", kernel.MaxBodyBytes+1) + "\n\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()
			c := kernel.Client{BaseURL: srv.URL}
			last, err := c.StreamSession(t.Context(), "s", 1, kernel.StreamHandler{
				Event: func(*v1.Event) error {
					if !tc.valid {
						t.Error("invalid event delivered")
					}
					return nil
				},
				Delta: func(*v1.LiveDelta) error { t.Error("invalid delta delivered"); return nil },
			})
			if tc.valid {
				if last != 42 || !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("valid multiline frame rejected: %v", err)
				}
			} else if last != 1 || !errors.Is(err, kernel.ErrInvalidResponse) {
				t.Fatalf("cursor %d, err %v", last, err)
			}
		})
	}
}

func TestSessionGatewayUsesCurrentCredentials(t *testing.T) {
	tokens := make(chan string, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tokens <- r.Header.Get("Authorization")
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/sessions/s/inputs":
			raw, _ := io.ReadAll(r.Body)
			if !strings.Contains(string(raw), `"content":[{"text":{"text":"body"}}]`) || !strings.Contains(string(raw), `"inputId":"stable"`) {
				t.Error("missing typed content or stable input id")
			}
			w.WriteHeader(202)
			_, _ = io.WriteString(w, `{"execId":"e","steered":true,"duplicate":true}`)
		case "POST /v1/sessions/s/executions/e/interrupt":
			w.WriteHeader(204)
		case "POST /v1/sessions/s/approvals/a":
			raw, _ := io.ReadAll(r.Body)
			if !strings.Contains(string(raw), `"approve":false`) {
				t.Error("missing decision")
			}
			w.WriteHeader(204)
		default:
			t.Error("unexpected request")
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	versions := []string{"one", "two", "three", ""}
	c := kernel.Client{BaseURL: srv.URL, Token: "stale", TokenSource: func(context.Context) (string, error) { v := versions[0]; versions = versions[1:]; return v, nil }}
	out, err := c.SubmitInput(t.Context(), "s", kernel.SubmitInputRequest{InputID: "stable", Content: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "body"}}}}})
	if err != nil || !out.GetSteered() || !out.GetDuplicate() || out.GetExecId() != "e" {
		t.Fatalf("invalid input receipt: %v", err)
	}
	if err := c.InterruptExecution(t.Context(), "s", "e"); err != nil {
		t.Fatal(err)
	}
	if err := c.DecideApproval(t.Context(), "s", "a", false); err != nil {
		t.Fatal(err)
	}
	if err := c.DecideApproval(t.Context(), "s", "a", true); err == nil {
		t.Fatal("empty dynamic token must not fall back to another identity")
	}
	if len(tokens) != 3 || <-tokens != "Bearer one" || <-tokens != "Bearer two" || <-tokens != "Bearer three" {
		t.Fatal("unexpected identity on wire")
	}
}

func TestSessionGatewayDisallowsRedirects(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/other" {
			t.Error("unexpected redirect")
			w.WriteHeader(204)
			return
		}
		http.Redirect(w, r, "/other", http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	c := kernel.Client{BaseURL: srv.URL, HTTP: srv.Client(), Token: "token"}
	if err := c.DecideApproval(t.Context(), "s", "a", true); err == nil {
		t.Fatal("redirect was accepted as a confirmation")
	}
}

func TestSessionGatewayCredentialErrorsArePrivate(t *testing.T) {
	cause := errors.New("secret-marker")
	c := kernel.Client{BaseURL: "http://example.invalid", TokenSource: func(context.Context) (string, error) { return "", cause }}
	_, err := c.SubmitInput(t.Context(), "s", kernel.SubmitInputRequest{Text: "hello"})
	if !errors.Is(err, cause) || strings.Contains(err.Error(), "secret-marker") {
		t.Fatal("credential error must preserve cause without exposing source details")
	}
}

func TestClientRejectsWhitespaceStaticToken(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected HTTP request %s %s with whitespace static token", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c := kernel.Client{BaseURL: srv.URL, Token: "   \t\n", HTTP: srv.Client()}
	_, err := c.SubmitInput(t.Context(), "s", kernel.SubmitInputRequest{Text: "hello"})
	var credErr *kernel.CredentialError
	if !errors.As(err, &credErr) {
		t.Fatalf("SubmitInput err = %v, want *CredentialError", err)
	}
}
