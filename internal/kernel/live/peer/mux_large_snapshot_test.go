package peer

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
)

func TestMuxLargeHTMLUnicodeSnapshot(t *testing.T) {
	remote := live.NewMemBus()
	local := live.NewMemBus()
	srv := httptest.NewTestServer(t, Handler{Local: remote, Token: "secret"})
	bus := &Bus{
		Local:  local,
		Log:    memlog.New(),
		Self:   "http://self.internal",
		Token:  "secret",
		Client: srv.Client(),
		Retry:  10 * time.Millisecond,
	}

	const sid = "ses_v1_000_000_bigsnap"
	// "<>&" 在 Go encoding/json 默认设置下会被转义为 \u003c\u003e\u0026（膨胀 6 倍），
	// 256 KiB 原始快照编码后超过 1.5 MiB，远超旧版 1 MiB 扫描上限。
	big := strings.Repeat("<>&中", (256<<10)/6)
	if len(big) > 256<<10 {
		big = big[:256<<10]
	}
	remote.Publish(live.Delta{
		SessionID:  sid,
		ExecID:     "e1",
		ExecEpoch:  1,
		Generation: 1,
		ChunkSeq:   1,
		Text:       big,
	})

	deltas, follow, cancel := bus.SubscribeFollowing(sid)
	defer cancel()
	follow(srv.URL)

	select {
	case d := <-deltas:
		if !d.Snapshot || d.Text != big {
			t.Fatalf("unexpected snapshot: snapshot=%v len=%d want=%d", d.Snapshot, len(d.Text), len(big))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for large escaped snapshot over mux")
	}
}
