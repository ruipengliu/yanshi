package nodesdk

import (
	"encoding/binary"
	"os"
	"strings"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"google.golang.org/protobuf/proto"
)

func TestLedgerControlledDispatchPersistence(t *testing.T) {
	const id = "effcall:s:e"
	file := FileLedger{Dir: t.TempDir()}
	now := time.Unix(123, 45)
	for _, l := range []Ledger{file, NewMemLedger()} {
		for _, state := range []State{StateStarted, StateDone} {
			r := &Record{State: state, UpdatedAt: now, FirstStartedAt: now.Add(-time.Second), SessionID: "s", EffectID: "e", DispatchEpoch: 2, DeliveryNo: 3, ExecutionJTI: "exec", ApprovalJTI: "approval", CommandBindingSHA256: strings.Repeat("a", 64)}
			if state == StateDone {
				r.Result = &v2.InvokeResult{CallId: id, DispatchBinding: &v2.DispatchReceiptBinding{EffectId: "e"}}
			}
			if err := l.Put(id, r); err != nil {
				t.Fatal(err)
			}
			if r.Result != nil {
				r.Result.DispatchBinding.EffectId = "mutated"
			}
			got, err := l.Get(id)
			if err != nil || got.State != state || !got.UpdatedAt.Equal(now) || !got.FirstStartedAt.Equal(r.FirstStartedAt) || got.SessionID != "s" || got.EffectID != "e" || got.DispatchEpoch != 2 || got.DeliveryNo != 3 || got.ExecutionJTI != "exec" || got.ApprovalJTI != "approval" || got.CommandBindingSHA256 != r.CommandBindingSHA256 {
				t.Fatal(got, err)
			}
			if state == StateDone {
				if got.Result.GetDispatchBinding().GetEffectId() != "e" {
					t.Fatal(got)
				}
				got.Result.CallId = "mutated"
				if again, err := l.Get(id); err != nil || again.Result.GetCallId() != id {
					t.Fatal(again, err)
				}
			}
			if l == file {
				p, _ := file.path(id)
				b, err := os.ReadFile(p)
				if err != nil || string(b[:2]) != "Y3" {
					t.Fatal(err)
				}
			}
			if state == StateStarted {
				err = l.Forget("s")
			} else {
				err = l.Prune(now.Add(time.Second))
			}
			if err != nil {
				t.Fatal(err)
			}
			if got, err := l.Get(id); err != nil || got.State != StateNew {
				t.Fatal(got, err)
			}
		}
	}
}

func TestLedgerOldFormats(t *testing.T) {
	now := time.Unix(456, 789)
	res := &v2.InvokeResult{CallId: "old"}
	raw, err := proto.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	y2 := binary.BigEndian.AppendUint64([]byte{'Y', '2', byte(StateDone)}, uint64(now.UnixNano()))
	y2 = append(y2, 0, 1, 's')
	for sid, header := range map[string][]byte{"s": y2, "": {byte(StateDone)}} {
		r, err := decodeRecord("old", append(header, raw...), now)
		if err != nil || r.SessionID != sid || r.State != StateDone || !r.UpdatedAt.Equal(now) || !proto.Equal(r.Result, res) || r.CommandBindingSHA256 != "" {
			t.Fatal(r, err)
		}
	}
}
