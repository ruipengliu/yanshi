package e2e

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	sdk "github.com/ruipengliu/yanshi/sdk/go/outbox"
)

var errLostOutboxCommit = errors.New("outbox checkpoint committed; reply lost")

type abaCheckpoint struct {
	mu   sync.Mutex
	data abaCheckpointData
	lose bool
}

type abaCheckpointData struct {
	progress  map[sdk.PartitionKey]sdk.Checkpoint
	sessions  map[string]sdk.SessionCheckpoint
	claims    map[string]bool
	applied   map[string]string
	facts     map[string]uint64
	confirmed map[string]bool
}

func newABACheckpoint() *abaCheckpoint {
	return &abaCheckpoint{data: abaCheckpointData{
		progress: map[sdk.PartitionKey]sdk.Checkpoint{}, sessions: map[string]sdk.SessionCheckpoint{},
		claims: map[string]bool{}, applied: map[string]string{}, facts: map[string]uint64{}, confirmed: map[string]bool{},
	}}
}

func (s *abaCheckpoint) Partitions(context.Context) ([]sdk.PartitionKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Collect(maps.Keys(s.data.progress)), nil
}

func (s *abaCheckpoint) Load(_ context.Context, key sdk.PartitionKey) (sdk.Checkpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.data.progress[key]
	p.Pending = slices.Clone(p.Pending)
	return p, nil
}

func (s *abaCheckpoint) Session(_ context.Context, sid string) (sdk.SessionCheckpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data.sessions[sid], nil
}

func (s *abaCheckpoint) KnownSession(_ context.Context, after string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, key := range slices.Sorted(maps.Keys(s.data.sessions)) {
		if key > after {
			return key, nil
		}
	}
	return "", nil
}

func (s *abaCheckpoint) Update(_ context.Context, key sdk.PartitionKey, revision uint64, apply func(sdk.Tx) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.data
	if old.progress[key].Revision != revision {
		return errors.New("outbox checkpoint revision changed")
	}
	tx := &abaCheckpointTx{key: key, data: abaCheckpointData{
		progress: maps.Clone(old.progress), sessions: maps.Clone(old.sessions), claims: maps.Clone(old.claims),
		applied: maps.Clone(old.applied), facts: maps.Clone(old.facts), confirmed: maps.Clone(old.confirmed),
	}}
	if err := apply(tx); err != nil {
		return err
	}
	s.data = tx.data
	if s.lose && len(s.data.applied) > len(old.applied) {
		s.lose = false
		return errLostOutboxCommit
	}
	return nil
}

type abaCheckpointTx struct {
	key  sdk.PartitionKey
	data abaCheckpointData
}

func (tx *abaCheckpointTx) Save(p sdk.Checkpoint) error {
	p.Pending = slices.Clone(p.Pending)
	tx.data.progress[tx.key] = p
	return nil
}

func (tx *abaCheckpointTx) Session(sid string) (sdk.SessionCheckpoint, error) {
	return tx.data.sessions[sid], nil
}

func (tx *abaCheckpointTx) SaveSession(sid string, state sdk.SessionCheckpoint) error {
	tx.data.sessions[sid] = state
	return nil
}

func (tx *abaCheckpointTx) ClaimEnvelope(id string) (bool, error) {
	fresh := !tx.data.claims[id]
	tx.data.claims[id] = true
	return fresh, nil
}

func (tx *abaCheckpointTx) ApplyEnvelope(e *v1.OutboxEnvelope) error {
	id := e.GetEnvelopeId()
	if _, exists := tx.data.applied[id]; exists {
		return errors.New("duplicate outbox effect")
	}
	tx.data.applied[id] = e.GetReason()
	return nil
}

func (tx *abaCheckpointTx) ApplyFacts(sid string, facts []*v1.Event) error {
	for _, fact := range facts {
		if fact.GetSeq() <= tx.data.facts[sid] {
			return errors.New("duplicate outbox fact")
		}
		tx.data.facts[sid] = fact.GetSeq()
	}
	return nil
}

func (tx *abaCheckpointTx) ConfirmDeletion(sid string) error {
	if tx.data.confirmed[sid] {
		return errors.New("duplicate outbox deletion confirmation")
	}
	tx.data.confirmed[sid] = true
	return nil
}

type abaAccounts []string

func (a abaAccounts) NextAccount(_ context.Context, after string) (string, error) {
	for _, owner := range a {
		if owner > after {
			return owner, nil
		}
	}
	return "", nil
}

func abaFollowing(state *abaCheckpoint, key sdk.PartitionKey) func() bool {
	return func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.data.progress[key].Phase == sdk.Follow
	}
}

func abaUntil(t *testing.T, c *sdk.Consumer, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for outbox consumer condition")
		}
		if _, err := c.Cycle(t.Context()); err != nil && !errors.Is(err, errLostOutboxCommit) {
			t.Fatalf("outbox consumer cycle: %v", err)
		}
	}
}
