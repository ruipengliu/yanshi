package node_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/node"
	"github.com/ruipengliu/yanshi/sdk/go/node/ledgertest"
)

func TestLedgerConformance(t *testing.T) {
	t.Run("mem", func(t *testing.T) {
		ledgertest.Run(t, func(*testing.T) node.Ledger { return node.NewMemLedger() })
	})
	t.Run("file", func(t *testing.T) {
		ledgertest.Run(t, func(t *testing.T) node.Ledger { return node.FileLedger{Dir: t.TempDir()} })
	})
}

func TestFileLedgerStructuredCallID(t *testing.T) {
	l := node.FileLedger{Dir: t.TempDir()}
	id := "node_eff:ses_v1_000_000_abc:eff_v1_000_" + strings.Repeat("a", 64)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	res := &v1.InvokeResult{CallId: id, Content: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "ok"}}}}}
	if err := l.Put(id, &node.Record{State: node.StateDone, Result: res, SessionID: "ses_1", UpdatedAt: t0}); err != nil {
		t.Fatalf("put structured id: %v", err)
	}
	got, err := l.Get(id)
	if err != nil || got.State != node.StateDone || got.Result.GetCallId() != id || got.SessionID != "ses_1" {
		t.Fatalf("get structured id = %+v, %v", got, err)
	}
	if err := l.Forget("ses_1"); err != nil {
		t.Fatalf("forget structured id: %v", err)
	}
	if got, err := l.Get(id); err != nil || got.State != node.StateNew {
		t.Fatalf("after forget = %+v, %v", got, err)
	}
	if err := l.Put(id, &node.Record{State: node.StateDone, Result: res, SessionID: "ses_2", UpdatedAt: t0}); err != nil {
		t.Fatalf("put structured id for prune: %v", err)
	}
	if err := l.Prune(t0.Add(time.Minute)); err != nil {
		t.Fatalf("prune structured id: %v", err)
	}
	if got, err := l.Get(id); err != nil || got.State != node.StateNew {
		t.Fatalf("after prune = %+v, %v", got, err)
	}
}

// TestFileLedgerReadsV1Records verifies that legacy v1 records (without session or timestamp) remain readable and are purged by file mtime.
func TestFileLedgerReadsV1Records(t *testing.T) {
	dir := t.TempDir()
	res, _ := proto.Marshal(&v1.InvokeResult{CallId: "old", IsError: true})
	if err := os.WriteFile(filepath.Join(dir, "old"), append([]byte{byte(node.StateDone)}, res...), 0o600); err != nil {
		t.Fatal(err)
	}
	l := node.FileLedger{Dir: dir}
	r, err := l.Get("old")
	if err != nil || r.State != node.StateDone || !r.Result.GetIsError() || r.SessionID != "" {
		t.Fatalf("v1 record = %+v, %v", r, err)
	}
	if err := l.Prune(time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if r, _ := l.Get("old"); r.State != node.StateDone {
		t.Fatal("pruned a fresh v1 record")
	}
	if err := l.Prune(time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if r, _ := l.Get("old"); r.State != node.StateNew {
		t.Fatal("old v1 record not pruned by modification time")
	}
}
