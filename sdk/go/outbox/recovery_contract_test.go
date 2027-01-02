package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"slices"
	"sync/atomic"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

type recoveryVector struct {
	Name, Cursor, Owner, AfterSession, Session, After, Snapshot string
	Index, Status                                               int
	Error, Response                                             json.RawMessage
}

func TestRecoveryContract(t *testing.T) {
	var vectors struct {
		View, Page             json.RawMessage
		Starts, Pages, Invalid []recoveryVector
	}
	raw, err := os.ReadFile("../../../testdata/outbox/recovery.json")
	if err != nil || json.Unmarshal(raw, &vectors) != nil || len(vectors.Pages) == 0 || len(vectors.Starts) == 0 || len(vectors.Invalid) == 0 {
		t.Fatalf("invalid recovery vectors: %v", err)
	}
	for _, tc := range append(slices.Clone(vectors.Starts), vectors.Invalid...) {
		t.Run(tc.Name, func(t *testing.T) {
			invalid := tc.Response != nil
			var at atomic.Int32
			client := contractClient(t, func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				switch r.URL.Path {
				case "/v1/outbox/partitions":
					_, _ = w.Write(vectors.View)
				case "/v1/outbox/partitions/p/events":
					switch q.Get("token") {
					case "old":
						if tc.Status != 410 {
							t.Error("unexpected old token")
							return
						}
						w.WriteHeader(tc.Status)
						_, _ = w.Write(tc.Error)
					case "safe":
						if int(at.Load()) != len(vectors.Pages) {
							t.Error("follow before recovery")
						}
						_, _ = w.Write(vectors.Page)
					default:
						t.Error("unknown cursor")
					}
				case "/v1/outbox/partitions/p/recovery":
					i := int(at.Add(1)) - 1
					if i >= len(vectors.Pages) {
						t.Error("excess recovery calls")
						return
					}
					p := vectors.Pages[i]
					if q.Get("token") != "safe" || q.Get("end_user") != p.Owner || q.Get("after_session") != p.AfterSession ||
						q.Get("session_id") != p.Session || q.Get("after_seq") != p.After || q.Get("snapshot_seq") != p.Snapshot {
						t.Errorf("unexpected recovery position %d", i)
					}
					if invalid && i == tc.Index {
						p = tc
					}
					if p.Status != 0 {
						w.WriteHeader(p.Status)
					}
					_, _ = w.Write(p.Response)
				default:
					t.Error("unexpected endpoint")
				}
			})
			store := &recoveryStore{}
			if tc.Cursor != "" {
				store.checkpoint = Checkpoint{Phase: Follow, Cursor: tc.Cursor}
			}
			c, err := NewConsumer(client, store, store, Options{PageSize: 2})
			if err != nil {
				t.Fatal(err)
			}
			var count int
			for range 20 {
				count, err = c.Cycle(t.Context())
				if err != nil || count != 0 {
					break
				}
			}
			if invalid {
				if err == nil || int(at.Load()) != tc.Index+1 || store.checkpoint.Phase == Follow || len(store.gone) != 0 || count != 0 {
					t.Errorf("expected stop at page %d, got %d, phase=%s, gone=%d, count=%d, err=%v", tc.Index, at.Load(), store.checkpoint.Phase, len(store.gone), count, err)
				}
				return
			}
			if err != nil || count != 1 || store.checkpoint.Cursor != "next" || store.through != 4 ||
				!slices.Equal(store.facts, []uint64{2, 3}) || !slices.Equal(store.gone, []string{"z"}) {
				t.Errorf("incomplete recovery: %d, %v, state=%+v", count, err, store)
			}
		})
	}
}

type recoveryStore struct {
	pollStore
	through uint64
	facts   []uint64
	gone    []string
}

func (s *recoveryStore) NextAccount(_ context.Context, after string) (string, error) {
	if after == "" {
		return "u", nil
	}
	return "", nil
}

func (s *recoveryStore) KnownSession(_ context.Context, after string) (string, error) {
	return map[string]string{"": "t", "t": "z"}[after], nil
}

func (s *recoveryStore) Session(_ context.Context, id string) (SessionCheckpoint, error) {
	if id == "s" {
		return SessionCheckpoint{ThroughSeq: s.through}, nil
	}
	return SessionCheckpoint{}, nil
}

func (s *recoveryStore) Update(_ context.Context, _ PartitionKey, rev uint64, apply func(Tx) error) error {
	if s.checkpoint.Revision != rev {
		return errors.New("stale checkpoint")
	}
	// Simulate a serializable transaction rolling back on the first attempt; arguments consumed by the callback must not taint the next attempt.
	previous := &recoveryTx{pollTx: pollTx{store: &s.pollStore}, through: s.through}
	if err := apply(previous); err != nil {
		return err
	}
	clear(previous.saved.Pending)
	tx := &recoveryTx{pollTx: pollTx{store: &s.pollStore}, through: s.through}
	if err := apply(tx); err != nil {
		return err
	}
	s.checkpoint, s.through = tx.saved, tx.through
	s.facts = append(s.facts, tx.facts...)
	s.gone = append(s.gone, tx.gone...)
	return nil
}

type recoveryTx struct {
	pollTx
	through uint64
	facts   []uint64
	gone    []string
}

func (tx *recoveryTx) Session(id string) (SessionCheckpoint, error) {
	if id == "s" {
		return SessionCheckpoint{ThroughSeq: tx.through}, nil
	}
	return SessionCheckpoint{}, nil
}

func (tx *recoveryTx) SaveSession(id string, p SessionCheckpoint) error {
	if id == "s" {
		tx.through = p.ThroughSeq
	}
	return nil
}

func (tx *recoveryTx) ApplyFacts(_ string, events []*v1.Event) error {
	for _, e := range events {
		tx.facts = append(tx.facts, e.GetSeq())
		e.Reset()
	}
	return nil
}

func (tx *recoveryTx) ConfirmDeletion(id string) error {
	tx.gone = append(tx.gone, id)
	return nil
}
