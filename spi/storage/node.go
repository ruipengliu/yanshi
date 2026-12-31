package storage

import (
	"context"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi"
)

// Controlled zero-PII sentinel errors for device node directory and inbox stores.
var (
	ErrNodeNotFound           error = spi.NewError("node_not_found", "node: not found", ErrNotFound)
	ErrNodeConflict           error = spi.NewError("node_conflict", "node: conflicting inbox item", ErrConflict)
	ErrNodeUnsupportedPayload error = spi.NewError("node_unsupported_payload", "node: unsupported inbox payload version", ErrInvalid)
)

// NodeScope defines the visibility boundary of a device node: only sessions
// belonging to the same (BusinessLine, EndUser) may invoke the node.
type NodeScope struct {
	BusinessLine string
	EndUser      string
}

// NodeInfo describes a registered device node and its advertised capabilities.
type NodeInfo struct {
	DispatchSelection *v1.DispatchSelection
	NodeID            string
	Scope             NodeScope
	Label             string
	Kind              string
	HostApp           string
	Capabilities      []*v1.CapabilitySpec
	Online            bool
	LastSeen          time.Time
}

// Capability returns the named CapabilitySpec advertised by this node, or nil.
func (i *NodeInfo) Capability(name string) *v1.CapabilitySpec {
	for _, c := range i.Capabilities {
		if c.GetName() == name {
			return c
		}
	}
	return nil
}

// NodeDirectory persists device node registrations, labels, and online generations.
type NodeDirectory interface {
	// Register records the node and its capabilities as online, returning its
	// assigned label and monotonic connection generation.
	Register(ctx context.Context, info NodeInfo) (label string, gen uint64, err error)
	// SetOffline marks the node offline only if gen still matches the latest generation.
	SetOffline(ctx context.Context, endUser, nodeID string, gen uint64) error
	Get(ctx context.Context, endUser, nodeID string) (*NodeInfo, error)
	// List returns all nodes (including offline) in scope sorted by label.
	List(ctx context.Context, scope NodeScope) ([]*NodeInfo, error)
	// DeleteScope erases all nodes in scope (end-user erasure) and returns deleted node IDs.
	DeleteScope(ctx context.Context, scope NodeScope) ([]string, error)
}

// NodeInbox persists pending invocations awaiting delivery to a device node.
type NodeInbox interface {
	PutItem(ctx context.Context, endUser, nodeID string, item *v1.InboxItem) error
	PendingItems(ctx context.Context, endUser, nodeID string) ([]*v1.InboxItem, uint64, error)
	Put(ctx context.Context, endUser, nodeID string, inv *v1.DispatchInvoke) error
	Remove(ctx context.Context, endUser, nodeID, callID string) error
	RemoveAndDropEmptyVersion(ctx context.Context, endUser, nodeID, callID string) error
	RemoveSession(ctx context.Context, endUser, sessionID string) error
	Pending(ctx context.Context, endUser, nodeID string) ([]*v1.DispatchInvoke, uint64, error)
	Wait(ctx context.Context, endUser, nodeID string, version uint64) error
}
