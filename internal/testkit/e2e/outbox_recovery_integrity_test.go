package e2e

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	sdk "github.com/ruipengliu/yanshi/sdk/go/outbox"
)

type brokenRecoveryIndex struct {
	lifecycle.Index
	mode, sid string
}

func (x brokenRecoveryIndex) ListStable(_ context.Context, line, owner, _ string, _ int) ([]*lifecycle.Session, string, error) {
	one := &lifecycle.Session{ID: x.sid, BusinessLine: line, EndUser: owner}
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

func (l brokenRecoveryLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v2.Event, error) {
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
		return []*v2.Event{page[0], bad}, nil
	}
	return page, err
}

func TestOutboxV2RecoveryRejectsUnboundPages(t *testing.T) {
	ctx := t.Context()
	clk := clock.Real{}
	loc := splitLocator(t)
	parts := map[int]wiring.Stores{}
	for _, id := range loc.Shards() {
		parts[id] = wiring.MemoryShard(clk, loc)
	}
	stores, err := wiring.Sharded(ctx, loc, parts, wiring.ShardOptions{})
	executionMust(t, err)
	sid := keysIn(t, loc, 0, "user")
	for _, mode := range []string{"line", "owner", "slot", "duplicate", "cursor", "foreign", "gap", "rewind"} {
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
