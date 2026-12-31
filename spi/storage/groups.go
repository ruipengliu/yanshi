package storage

import (
	"fmt"
	"reflect"

	"github.com/ruipengliu/yanshi/spi"
)

// Ledger owns authoritative session facts, idempotency and deletion barriers.
// RunSessionTx must bind writes to one transaction. AppendAndEnqueue must
// commit the log, outbox and queue together across the logical groups.
type Ledger struct {
	Log       EventLog
	Waking    WakingLog
	SessionTx SessionTxManager
	Effects   EffectBackend
	Proposals ProposalStore
	Deletions DeletionStore
}

// Coordination provides work leases and a separate reclamation queue.
type Coordination struct {
	Queue        WorkQueue
	JanitorQueue WorkQueue
}

// Projection holds derived indexes and an optional replay cache.
type Projection struct {
	Index        SessionIndex
	InputIndex   InputIndexStore
	Interactions InteractionIndexStore
	Snapshots    SnapshotStore
}

// History describes optional cold history and managed artifact metadata.
type History struct {
	Archives     ArchiveStore
	ArtifactMeta ArtifactMetaStore
}

// Delivery provides the durable outbox and optional device delivery pair.
type Delivery struct {
	Outbox OutboxStore
	Nodes  NodeDirectory
	Inbox  NodeInbox
}

// Ledger returns the backend's authoritative stores.
func (c CoreStores) Ledger() Ledger {
	return Ledger{Log: c.Log, Waking: c.Waking, SessionTx: c.SessionTx, Effects: c.Effects, Proposals: c.Proposals, Deletions: c.Deletions}
}

// Coordination returns the backend's lease queues.
func (c CoreStores) Coordination() Coordination {
	return Coordination{Queue: c.Queue, JanitorQueue: c.JanitorQueue}
}

// Projection returns the backend's indexes and snapshot cache.
func (c CoreStores) Projection() Projection {
	return Projection{Index: c.Index, InputIndex: c.InputIndex, Interactions: c.Interactions, Snapshots: c.Snapshots}
}

// History returns the backend's history and artifact stores.
func (c CoreStores) History() History {
	return History{Archives: c.Archives, ArtifactMeta: c.ArtifactMeta}
}

// Delivery returns the backend's outbox and device stores.
func (c CoreStores) Delivery() Delivery {
	return Delivery{Outbox: c.Outbox, Nodes: c.Nodes, Inbox: c.Inbox}
}

// ValidateForRoles checks store availability, not transaction semantics.
// Production requires input and interaction indexes, plus a reclamation queue
// for the janitor role. Device delivery requires both Nodes and Inbox.
// Omit optional stores with a nil interface, never a typed nil.
func (c CoreStores) ValidateForRoles(prod spi.ProductionMode, roles map[spi.Role]bool) error {
	for _, req := range []struct {
		name     string
		store    any
		required bool
	}{
		{"Log", c.Log, true}, {"Waking", c.Waking, true}, {"SessionTx", c.SessionTx, true},
		{"Effects", c.Effects, true}, {"Proposals", c.Proposals, true}, {"Deletions", c.Deletions, true},
		{"Queue", c.Queue, true}, {"JanitorQueue", c.JanitorQueue, bool(prod) && roles[spi.RoleJanitor]},
		{"Index", c.Index, true}, {"InputIndex", c.InputIndex, bool(prod)}, {"Interactions", c.Interactions, bool(prod)}, {"Snapshots", c.Snapshots, false},
		{"Archives", c.Archives, false}, {"ArtifactMeta", c.ArtifactMeta, true},
		{"Outbox", c.Outbox, true}, {"Nodes", c.Nodes, c.Inbox != nil}, {"Inbox", c.Inbox, c.Nodes != nil},
	} {
		if (req.required || req.store != nil) && missing(req.store) {
			return fmt.Errorf("%w: missing CoreStores.%s", ErrInvalid, req.name)
		}
	}
	return nil
}

func missing(store any) bool {
	v := reflect.ValueOf(store)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return v.IsNil()
	default:
		return false
	}
}

// Validate checks the transaction-bound stores before any write. A backend
// offering an interaction index must bind it to the transaction as well.
func (tx TxStores) Validate(requireInteractions bool) error {
	if missing(tx.Log) || missing(tx.Waking) || missing(tx.Effects) || missing(tx.Proposals) || missing(tx.Deletions) ||
		((requireInteractions || tx.Interactions != nil) && missing(tx.Interactions)) ||
		(tx.DeletionGuard != nil && missing(tx.DeletionGuard)) {
		return fmt.Errorf("%w: incomplete session transaction", ErrInvalid)
	}
	return nil
}
