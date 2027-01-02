package e2e

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	sdk "github.com/ruipengliu/yanshi/sdk/go/outbox"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func TestOutboxV2RecoveryDuringCreation(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.Real{}
			stores := wiring.Memory(clk)
			if backend == "postgres" {
				pool, n := pgtest.Fresh(t)
				stores = pgwiring.Postgres(pool, n, clk)
			}
			blobs := artifact.NewMemBlobs()
			k := wiring.New(stores, wiring.Options{Clock: clk, Blobs: blobs})
			const pending, present = "ses_v1_000_000_a", "ses_v1_000_000_b"
			for _, sid := range []string{pending, present} {
				_, err := stores.Index.Put(ctx, &lifecycle.Session{ID: sid, BusinessLine: "biz", EndUser: "user",
					CreatedAt: time.Now(), LastInputAt: time.Now()})
				executionMust(t, err)
			}
			stPresent := &session.State{SessionID: present}
			executionMust(t, k.Store.Commit(ctx, stPresent,
				&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "biz", EndUser: "user", Target: &v1.TargetRef{TargetId: "companion", Version: "1"}}}},
				&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{InputId: "first", ExecId: "exec", Input: textBlocks("hello")}}},
				&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", ExecEpoch: 1, BizVersion: "1"}}},
			))
			var (
				manifest storage.ArchiveManifest
				ok       bool
				err      error
			)
			for deadline := time.Now().Add(5 * time.Second); ; {
				manifest, ok, err = k.Store.ArchiveSession(ctx, present, 3)
				if !errors.Is(err, storage.ErrNotReady) || !time.Now().Before(deadline) {
					break
				}
				time.Sleep(15 * time.Millisecond)
			}
			executionMust(t, err)
			if !ok {
				t.Fatal("archive skipped")
			}
			scope, err := service.SessionScope(ctx, k.Store, present)
			executionMust(t, err)
			if scope.BusinessLine != "biz" || scope.EndUser != "user" {
				t.Fatal("cold session ownership lost")
			}
			executionMust(t, stores.InputIndex.DeleteSession(ctx, present))
			status, err := k.Service.InputStatus(ctx, present, "first")
			executionMust(t, err)
			if !status.Found || status.AcceptedSeq != 2 {
				t.Fatal("cold acceptance lost")
			}
			loaded, err := k.Service.Load(ctx, present)
			executionMust(t, err)
			facts, err := k.Service.Conversation(ctx, loaded)
			executionMust(t, err)
			if len(facts) != 1 || facts[0].GetSeq() != 2 {
				t.Fatal("missing archived input")
			}
			executionMust(t, stores.Snapshots.Delete(ctx, present))
			rebuilt, err := k.Service.Load(ctx, present)
			executionMust(t, err)
			if rebuilt.Seq != 3 || rebuilt.Created.GetEndUser() != "user" {
				t.Fatal("failed to rebuild from archive")
			}
			tokens := testOutboxCodec(t)
			srv := httptest.NewServer((&httpapi.Server{Service: k.Service, Outbox: stores.Outbox, OutboxTokens: tokens}).Handler())
			defer srv.Close()
			client, err := sdk.NewClient(srv.URL, "biz", nil, nil, srv.Client())
			executionMust(t, err)
			view, err := client.Discover(ctx)
			executionMust(t, err)
			part := view.GetPartitions()[0]
			page, err := client.Account(ctx, part.GetHandle(), part.GetRecoveryToken(), "user", "", 1)
			executionMust(t, err)
			if len(page.GetSessionIds()) != 0 || page.GetNextSession() != pending {
				t.Error("a pending creation must advance only the index cursor")
			}
			if _, err := client.Facts(ctx, part.GetHandle(), part.GetRecoveryToken(), pending, 0, 0, 1); err == nil || errors.Is(err, sdk.ErrDeleted) {
				t.Errorf("an empty log is not evidence of deletion: %v", err)
			}
			state := newABACheckpoint()
			c, err := sdk.NewConsumer(client, abaAccounts{"user"}, state, sdk.Options{PageSize: 1})
			executionMust(t, err)
			key := sdk.PartitionKey{Handle: part.GetHandle(), Single: true}
			abaUntil(t, c, abaFollowing(state, key))
			if state.data.confirmed[pending] || state.data.sessions[pending].Gone || state.data.sessions[present].ThroughSeq != 3 {
				t.Error("recovery falsely confirmed deletion or skipped the next page")
			}
			// 在固定恢复水位之后完成创建和关闭。必须实际交付信封，不能仅认领后跳过。
			st := &session.State{SessionID: pending}
			executionMust(t, k.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
				BusinessLine: "biz", EndUser: "user", Target: &v1.TargetRef{TargetId: "companion", Version: "1"},
			}}}))
			executionMust(t, k.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{Reason: "fixture"}}}))
			id := outbox.ID(pending, 2, outbox.SessionClosed)
			abaUntil(t, c, func() bool { return state.data.claims[id] })
			if _, ok := state.data.applied[id]; !ok {
				t.Error("cursor advanced past the first real envelope")
			}
			executionMust(t, k.Service.Delete(ctx, present, "service", ""))
			if _, err := k.Service.Load(ctx, present); !errors.Is(err, service.ErrNotFound) {
				t.Fatalf("visible after tombstone: %v", err)
			}
			did, err := k.Janitor("archive", nil).Step(ctx)
			executionMust(t, err)
			if !did {
				t.Fatal("janitor did not run")
			}
			if len(manifest.Segments) == 0 {
				t.Fatal("archive manifest missing segments")
			}
			for _, seg := range manifest.Segments {
				if _, err := blobs.Get(ctx, seg.BlobKey); !errors.Is(err, artifact.ErrNotFound) {
					t.Fatalf("cold object %s survived deletion: %v", seg.BlobKey, err)
				}
			}
			if _, found, err := stores.Archives.GetManifest(ctx, present); found || err != nil {
				t.Fatal("manifest survived deletion")
			}
			if _, err := k.Service.Load(ctx, present); !errors.Is(err, service.ErrNotFound) {
				t.Fatalf("resurrected: %v", err)
			}
		})
	}
}

type brokenRecoveryIndex struct {
	lifecycle.Index
	mode, sid string
}

func (x brokenRecoveryIndex) List(_ context.Context, q storage.SessionListQuery) ([]*lifecycle.Session, string, error) {
	one := &lifecycle.Session{ID: x.sid, BusinessLine: q.BusinessLine, EndUser: q.EndUser}
	page := []*lifecycle.Session{one}
	var next string
	switch x.mode {
	case "line":
		one.BusinessLine = "other"
	case "owner":
		one.EndUser = "other"
	case "slot":
		one.ID = "invalid-session"
	case "duplicate":
		page = append(page, one)
	case "cursor":
		next = x.sid + "skip"
	}
	return page, next, nil
}

type brokenRecoveryLog struct {
	eventlog.Log
	mode string
}

func (l brokenRecoveryLog) ReadCreations(ctx context.Context, ids []string) ([]*v1.Event, error) {
	rows, err := eventlog.Creations(ctx, l.Log, ids)
	if err == nil && len(rows) > 0 {
		bad := proto.CloneOf(rows[0])
		switch l.mode {
		case "short":
			return rows[1:], nil
		case "swapped":
			bad.SessionId = "ses_v1_000_000_other"
		case "wrong_user":
			bad.GetSessionCreated().EndUser = "other"
		case "wrong_line":
			bad.GetSessionCreated().BusinessLine = "another"
		case "no_creation":
			bad.Payload = nil
		}
		rows[0] = bad
	}
	return rows, err
}

func (l brokenRecoveryLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	page, err := l.Log.Read(ctx, sid, after, limit)
	if err == nil && limit == 2 && len(page) == 2 {
		bad := proto.CloneOf(page[1])
		switch l.mode {
		case "foreign":
			bad.SessionId = "ses_v1_000_000_other"
		case "gap":
			bad.Seq++
		case "rewind":
			bad.Seq--
		}
		return []*v1.Event{page[0], bad}, nil
	}
	return page, err
}

func TestOutboxV1RecoveryRejectsUnboundPages(t *testing.T) {
	ctx := t.Context()
	clk := clock.Real{}
	stores := wiring.Memory(clk)
	sid := "ses_v1_000_000_recovery"
	for _, mode := range []string{"line", "owner", "duplicate", "cursor", "foreign", "gap", "rewind",
		"short", "swapped", "wrong_user", "wrong_line", "no_creation"} {
		t.Run(mode, func(t *testing.T) {
			k := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk})
			seedExecution(ctx, t, k.Store, sid)
			k.Service.Index = brokenRecoveryIndex{Index: k.Service.Index, mode: mode, sid: sid}
			k.Store.Log = brokenRecoveryLog{Log: k.Store.Log, mode: mode}
			srv := httptest.NewServer((&httpapi.Server{Service: k.Service, Outbox: stores.Outbox, OutboxTokens: testOutboxCodec(t)}).Handler())
			defer srv.Close()
			// 观察实际状态码，不允许客户端的第二道校验掩盖服务端的错误放行。
			var status int
			rt := srv.Client().Transport
			hc := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				resp, err := rt.RoundTrip(r)
				if err == nil {
					status = resp.StatusCode
				}
				return resp, err
			})}
			client, err := sdk.NewClient(srv.URL, "biz", nil, nil, hc)
			executionMust(t, err)
			view, err := client.Discover(ctx)
			executionMust(t, err)
			part := view.GetPartitions()[0]
			switch mode {
			case "foreign", "gap", "rewind":
				_, err = client.Facts(ctx, part.GetHandle(), part.GetRecoveryToken(), sid, 0, 0, 2)
			default:
				_, err = client.Account(ctx, part.GetHandle(), part.GetRecoveryToken(), "user", "", 2)
			}
			if status < 500 || err == nil || errors.Is(err, sdk.ErrDeleted) {
				t.Errorf("invalid storage page exposed a usable response or deletion: status=%d", status)
			}
		})
	}
}
