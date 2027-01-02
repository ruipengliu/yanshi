package outbox

import (
	"context"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestFollowCountsCommittedAttempt(t *testing.T) {
	store := &consumerTestStore{attempts: 2}
	c := &Consumer{store: store, source: consumerTestSource{t: t, page: &v1.ReadOutboxResponse{
		NextToken: "next",
		Events:    []*v1.OutboxEnvelope{{EnvelopeId: "e1", SessionId: "s1", BusinessLine: "bl", Seq: 1, Kind: "session_closed"}},
	}}}
	n, err := c.follow(t.Context(), PartitionKey{Handle: "partition"}, Checkpoint{Cursor: "old"})
	if err != nil || n != 1 || store.committed.applied != 1 || store.committed.saved.Cursor != "next" {
		t.Fatalf("follow = %d, %v; committed = %+v", n, err, store.committed)
	}
}

func TestFollowRejectsContradictoryDeletionFromSource(t *testing.T) {
	store := &consumerTestStore{attempts: 1}
	c := &Consumer{store: store, source: consumerTestSource{t: t, page: &v1.ReadOutboxResponse{
		NextToken: "next",
		Events: []*v1.OutboxEnvelope{
			{EnvelopeId: "e1", SessionId: "s1", BusinessLine: "bl", Seq: 1, Kind: "session_closed"},
			{EnvelopeId: "e2", SessionId: "s1", BusinessLine: "bl", Seq: 3, Kind: "session_deleted"},
		},
	}}}
	n, err := c.follow(t.Context(), PartitionKey{Handle: "partition"}, Checkpoint{Cursor: "old"})
	if err == nil || n != 0 || store.committed.applied != 0 || store.committed.saved.Cursor != "" || store.committed.session.Gone {
		t.Fatalf("contradictory deletion affected checkpoint: n=%d, err=%v, tx=%+v", n, err, store.committed)
	}
}

func TestScanSkipsCoveredSnapshot(t *testing.T) {
	for _, tt := range []struct {
		name    string
		through uint64
	}{{"at snapshot", 7}, {"past snapshot", 8}} {
		t.Run(tt.name, func(t *testing.T) {
			store := &consumerTestStore{attempts: 1, known: SessionCheckpoint{ThroughSeq: tt.through}}
			c := &Consumer{store: store, source: consumerTestSource{t: t}}
			p := Checkpoint{Revision: 2, Phase: Scan, Owner: "owner", Pending: []string{"s1", "s2"}, SnapshotSeq: 7}
			_, sid, err := c.scan(t.Context(), PartitionKey{Handle: "partition"}, p)
			saved := store.committed.saved
			if err != nil || sid != "s1" || saved.Revision != 3 || saved.SnapshotSeq != 0 ||
				len(saved.Pending) != 1 || saved.Pending[0] != "s2" {
				t.Fatalf("scan = %q, %v; checkpoint = %+v", sid, err, saved)
			}
		})
	}
}

type consumerTestSource struct {
	Source
	t    *testing.T
	page *v1.ReadOutboxResponse
}

func (s consumerTestSource) Read(context.Context, string, string, int) (*v1.ReadOutboxResponse, error) {
	return s.page, nil
}

func (s consumerTestSource) Facts(context.Context, string, string, string, uint64, uint64, int) (*v1.RecoverOutboxResponse, error) {
	s.t.Helper()
	s.t.Fatal("已覆盖的快照仍发起了补读请求")
	return nil, nil
}

type consumerTestStore struct {
	CheckpointStore
	attempts  int
	known     SessionCheckpoint
	committed consumerTestTx
}

func (s *consumerTestStore) Session(context.Context, string) (SessionCheckpoint, error) {
	return s.known, nil
}

func (s *consumerTestStore) Update(_ context.Context, _ PartitionKey, _ uint64, apply func(Tx) error) error {
	var tx consumerTestTx
	for range s.attempts {
		// Every attempt starts from the same committed state; only the final attempt commits.
		tx = consumerTestTx{session: s.known}
		if err := apply(&tx); err != nil {
			return err
		}
	}
	s.committed = tx
	return nil
}

type consumerTestTx struct {
	Tx
	saved   Checkpoint
	session SessionCheckpoint
	applied int
}

func (tx *consumerTestTx) Save(p Checkpoint) error {
	tx.saved = p
	return nil
}

func (tx *consumerTestTx) Session(string) (SessionCheckpoint, error) { return tx.session, nil }

func (tx *consumerTestTx) SaveSession(_ string, state SessionCheckpoint) error {
	tx.session = state
	return nil
}

func (tx *consumerTestTx) ClaimEnvelope(string) (bool, error) { return tx.applied == 0, nil }

func (tx *consumerTestTx) ApplyEnvelope(*v1.OutboxEnvelope) error {
	tx.applied++
	return nil
}
