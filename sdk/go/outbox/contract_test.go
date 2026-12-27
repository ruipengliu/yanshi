package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// 三种 SDK 共用真实响应格式和相同的消费、丢回包及错误分类断言。
func TestOutboxContract(t *testing.T) {
	var vectors struct {
		DefaultKinds []string
		Poll         []struct {
			Name, Cursor     string
			Kinds            []string
			Discovery, Page  json.RawMessage
			Invalid, Retry   bool
			Reads, Delivered int
		}
		Errors []struct {
			Name, Op, Raw, Want string
			Status, Pad         int
			Truncated           bool
		}
	}
	raw, err := os.ReadFile("../../../testdata/outbox/contract.json")
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(raw, &vectors); err != nil || len(vectors.Poll) == 0 || len(vectors.Errors) == 0 {
		t.Fatalf("invalid vectors: %v", err)
	}
	for _, tc := range vectors.Poll {
		t.Run(tc.Name, func(t *testing.T) {
			var reads atomic.Int32
			client := contractClient(t, func(w http.ResponseWriter, r *http.Request) {
				if len(tc.Kinds) == 0 && !slices.Equal(r.URL.Query()["kinds"], vectors.DefaultKinds) {
					t.Error("unexpected default outbox filter")
				}
				if r.URL.Path == "/v2/outbox/partitions" {
					_, _ = w.Write(tc.Discovery)
					return
				}
				reads.Add(1)
				if r.URL.Path != "/v2/outbox/partitions/p/events" || r.URL.Query().Get("token") != "old" {
					t.Error("unexpected partition or cursor")
				}
				_, _ = w.Write(tc.Page)
			}, tc.Kinds...)
			store := &pollStore{checkpoint: Checkpoint{Phase: Follow, Cursor: "old"}, fail: tc.Retry}
			poll := func() (int, error) {
				c, err := NewConsumer(client, store, store, Options{PageSize: 2})
				if err != nil {
					t.Fatal(err)
				}
				return c.Cycle(t.Context())
			}
			if tc.Retry {
				if n, err := poll(); !errors.Is(err, errHandler) || n != 0 || store.checkpoint.Cursor != "old" {
					t.Fatal("advanced on handler failure")
				}
			}
			n, err := poll()
			if (err != nil) != tc.Invalid || n != tc.Delivered || int(reads.Load()) != tc.Reads || store.checkpoint.Cursor != tc.Cursor || (tc.Invalid && store.calls != 0) {
				t.Fatalf("poll = %d, %v, reads=%d cursor=%q handler calls=%d", n, err, reads.Load(), store.checkpoint.Cursor, store.calls)
			}
		})
	}
	for _, tc := range vectors.Errors {
		t.Run(tc.Name, func(t *testing.T) {
			client := contractClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/redirect" {
					t.Error("followed redirect")
				}
				w.Header().Set("Location", "/redirect")
				body := tc.Raw + strings.Repeat(" ", tc.Pad)
				if tc.Truncated {
					w.Header().Set("Content-Length", strconv.Itoa(len(body)+1))
				}
				w.WriteHeader(tc.Status)
				_, _ = io.WriteString(w, body)
			})
			var err error
			switch tc.Op {
			case "facts":
				_, err = client.Facts(t.Context(), "p", "h", "s", 0, 0, 1)
			case "account":
				_, err = client.Account(t.Context(), "p", "h", "owner", "", 1)
			case "read":
				_, err = client.Read(t.Context(), "p", "old", 1)
			default:
				t.Fatal("unknown operation")
			}
			if err == nil || strings.Contains(err.Error(), "private-marker") {
				t.Fatal("expected a safe error")
			}
			got := "generic"
			for code, cause := range map[string]error{"deleted": ErrDeleted, "partition": ErrPartition, "expired": ErrExpired, "epoch": ErrEpoch} {
				if errors.Is(err, cause) {
					got = code
				}
			}
			if got != tc.Want {
				t.Fatalf("classified %s, want %s", got, tc.Want)
			}
		})
	}
}

func contractClient(t *testing.T, handler http.HandlerFunc, kinds ...string) *Client {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	c, err := NewClient(srv.URL, "bl", kinds, nil, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	return c
}

type pollStore struct {
	CheckpointStore
	Accounts
	checkpoint Checkpoint
	fail       bool
	calls      int
}

func (*pollStore) Partitions(context.Context) ([]PartitionKey, error)       { return nil, nil }
func (s *pollStore) Load(context.Context, PartitionKey) (Checkpoint, error) { return s.checkpoint, nil }
func (s *pollStore) Update(_ context.Context, _ PartitionKey, _ uint64, apply func(Tx) error) error {
	tx := &pollTx{store: s}
	if err := apply(tx); err != nil {
		return err
	}
	s.checkpoint = tx.saved
	return nil
}

type pollTx struct {
	consumerTestTx
	store     *pollStore
	sessionID string
}

var errHandler = errors.New("handler aborted")

func (tx *pollTx) ApplyEnvelope(e *v2.OutboxEnvelope) error {
	tx.store.calls++
	if tx.store.fail {
		tx.store.fail = false
		return errHandler
	}
	if e.GetKind() == "session_closed" && e.GetSeq() != 9007199254740993 {
		return errors.New("lost 64-bit precision")
	}
	// 业务方可能在落库后清空输入，不能据此改变要保存的会话身份。
	tx.sessionID = e.GetSessionId()
	e.Reset()
	return nil
}

func (tx *pollTx) SaveSession(id string, state SessionCheckpoint) error {
	if id == "" || id != tx.sessionID {
		return errors.New("session binding changed after applying envelope")
	}
	return tx.consumerTestTx.SaveSession(id, state)
}

func TestEndpointAndErrorPrivacy(t *testing.T) {
	for _, url := range []string{"https://private-marker@host", "https://host?private-marker", "https://host#private-marker"} {
		if _, err := NewClient(url, "bl", nil, nil, nil); err == nil || strings.Contains(err.Error(), "private-marker") {
			t.Fatal("unsafe endpoint")
		}
	}
	c, err := NewClient("https://example.invalid", "bl", nil, func(context.Context) (string, error) { return "", errors.New("private-marker") }, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Discover(t.Context()); err == nil || strings.Contains(err.Error(), "private-marker") {
		t.Fatal("unsafe credential failure")
	}
}
