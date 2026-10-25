package xinli_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"yanshi/internal/lifecycle"
	"yanshi/internal/xinli"
)

func TestReusedCallIDCannotChangeBusinessResult(t *testing.T) {
	s := xinli.NewMemStore()
	x := xinli.New(s)
	r := xinli.Request{Owner: xinli.Owner{BusinessLine: "bl", EndUser: "u"}, SessionID: "day", CallID: "call", Tool: "file_exchange", Arguments: json.RawMessage(`{"exchange":"x1.0","title":"装修","summary":"原来的约定","project":{"match":"new","name":"装修"}}`)}
	if _, err := x.Invoke(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	r.Arguments = json.RawMessage(`{"exchange":"x1.0","title":"装修","summary":"不应取代原约定","project":{"match":"new","name":"装修"}}`)
	if _, err := x.Invoke(t.Context(), r); err == nil {
		t.Fatal("reused call id changed its arguments")
	}
	st, err := x.State(t.Context(), "bl", "u")
	if err != nil || len(st.Projects) != 1 || len(st.Exchanges) != 1 || st.Exchanges[0].Summary != "原来的约定" {
		t.Fatalf("rejected retry changed business data: %+v, %v", st, err)
	}
}

func TestCallIDsAreScopedToTheirSession(t *testing.T) {
	x := xinli.New(xinli.NewMemStore())
	for _, sid := range []string{"first-day", "second-day"} {
		r := xinli.Request{Owner: xinli.Owner{BusinessLine: "bl", EndUser: "u"}, SessionID: sid, CallID: "same-call", Tool: "file_exchange", Arguments: json.RawMessage(`{"exchange":"x1.0","title":"装修","summary":"各自的交谈","project":{"match":"none"}}`)}
		if _, err := x.Invoke(t.Context(), r); err != nil {
			t.Fatalf("call id collided across sessions: %v", err)
		}
	}
	st, err := x.State(t.Context(), "bl", "u")
	if err != nil || len(st.Exchanges) != 2 {
		t.Fatalf("one session hid the other's write: %+v, %v", st, err)
	}
}

type deleteAfterWrite struct {
	xinli.Store
	deletions lifecycle.Deletions
	replyErr  error
}

func (s deleteAfterWrite) Update(ctx context.Context, o xinli.Owner, decide func(*xinli.Data) error) error {
	if err := s.Store.Update(ctx, o, decide); err != nil {
		return err
	}
	_, err := s.deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: "day", BusinessLine: "bl", RequestedAt: time.Date(2026, 10, 25, 0, 0, 0, 0, time.UTC)})
	return errors.Join(err, s.replyErr)
}

func TestLostCommitResponseStillRechecksSourceDeletion(t *testing.T) {
	s := xinli.NewMemStore()
	deletions := lifecycle.NewMemDeletions()
	x := xinli.New(deleteAfterWrite{Store: s, deletions: deletions, replyErr: errors.New("commit response lost")})
	x.Deletions = deletions
	r := xinli.Request{Owner: xinli.Owner{BusinessLine: "bl", EndUser: "u"}, SessionID: "day", CallID: "call", Tool: "file_exchange", Arguments: json.RawMessage(`{"exchange":"x1.0","summary":"已交出的业务摘要","project":{"match":"none"}}`)}
	if _, err := x.Invoke(t.Context(), r); err == nil {
		t.Fatal("lost response was reported as success")
	}
	d, err := s.Read(t.Context(), r.Owner)
	if err != nil || len(d.Receipts) != 0 || len(d.Exchanges) != 1 {
		t.Fatalf("ambiguous commit skipped deletion recheck: %+v, %v", d, err)
	}
}

type unavailablePostcheck struct {
	lifecycle.Deletions
	reads int
}

type cancelAfterWrite struct {
	xinli.Store
	cancel context.CancelFunc
}

func (s cancelAfterWrite) Update(ctx context.Context, o xinli.Owner, decide func(*xinli.Data) error) error {
	if err := s.Store.Update(ctx, o, decide); err != nil {
		return err
	}
	s.cancel()
	return nil
}

type cancelAwareDeletions struct{ lifecycle.Deletions }

func (d cancelAwareDeletions) Get(ctx context.Context, sid string) (*lifecycle.Tombstone, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return d.Deletions.Get(ctx, sid)
}

func TestCancelledRequestStillKeepsCommittedReceipt(t *testing.T) {
	s := xinli.NewMemStore()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	x := xinli.New(cancelAfterWrite{Store: s, cancel: cancel})
	x.Deletions = cancelAwareDeletions{lifecycle.NewMemDeletions()}
	r := xinli.Request{Owner: xinli.Owner{BusinessLine: "bl", EndUser: "u"}, SessionID: "day", CallID: "call", Tool: "file_exchange", Arguments: json.RawMessage(`{"exchange":"x1.0","project":{"match":"new","name":"装修"},"commitments":[{"kind":"mine","content":"发报价"}]}`)}
	_, _ = x.Invoke(ctx, r)
	x = xinli.New(s)
	if _, err := x.Invoke(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	d, err := s.Read(t.Context(), r.Owner)
	if err != nil || d.NextC != 1 || len(d.Receipts) != 1 {
		t.Fatalf("request cancellation lost receipt and reallocated commitment: %+v, %v", d, err)
	}
}

func (d *unavailablePostcheck) Get(ctx context.Context, sid string) (*lifecycle.Tombstone, error) {
	d.reads++
	if d.reads == 2 {
		return nil, errors.New("deletion lookup unavailable after commit")
	}
	return d.Deletions.Get(ctx, sid)
}

func TestUnavailablePostcheckWithdrawsSessionReceipt(t *testing.T) {
	s := xinli.NewMemStore()
	x := xinli.New(s)
	x.Deletions = &unavailablePostcheck{Deletions: lifecycle.NewMemDeletions()}
	r := xinli.Request{Owner: xinli.Owner{BusinessLine: "bl", EndUser: "u"}, SessionID: "day", CallID: "call", Tool: "file_exchange", Arguments: json.RawMessage(`{"exchange":"x1.0","summary":"已交出的业务摘要","project":{"match":"none"}}`)}
	if _, err := x.Invoke(t.Context(), r); err == nil {
		t.Fatal("unconfirmed source deletion was reported as success")
	}
	d, err := s.Read(t.Context(), r.Owner)
	if err != nil || len(d.Receipts) != 0 || len(d.Exchanges) != 1 {
		t.Fatalf("unconfirmed postcheck retained session data: %+v, %v", d, err)
	}
}

func TestDeletionAfterWriteClearsSessionReceiptsAndKeepsFiledSummary(t *testing.T) {
	s := xinli.NewMemStore()
	deletions := lifecycle.NewMemDeletions()
	x := xinli.New(deleteAfterWrite{Store: s, deletions: deletions})
	x.Deletions = deletions
	r := xinli.Request{Owner: xinli.Owner{BusinessLine: "bl", EndUser: "u"}, SessionID: "day", CallID: "call", Tool: "file_exchange", Arguments: json.RawMessage(`{"exchange":"x1.0","title":"装修","summary":"已交出的业务摘要","project":{"match":"none"}}`)}
	if _, err := x.Invoke(t.Context(), r); err == nil {
		t.Fatal("in-flight source deletion was not rechecked")
	}
	d, err := s.Read(t.Context(), r.Owner)
	if err != nil || len(d.Receipts) != 0 || len(d.Exchanges) != 1 || d.Exchanges[0].Summary != "已交出的业务摘要" {
		t.Fatalf("deletion kept a receipt or cascaded into business data: %+v, %v", d, err)
	}
	if _, err := x.Invoke(t.Context(), r); err == nil {
		t.Fatal("deleted source was allowed to write again")
	}
}
