package storage

import (
	"context"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// ArtifactURIScheme is the Media.uri prefix for managed session artifacts.
const ArtifactURIScheme = "artifact://"

// Artifact purge lifecycle states.
const (
	ArtifactPurgeActive  = "active"
	ArtifactPurgeBlocked = "blocked"
	ArtifactPurgePurged  = "purged"
)

// ArtifactMeta records immutable metadata and purge state for a session artifact.
type ArtifactMeta struct {
	ID               string
	SessionID        string
	Name             string
	MimeType         string
	Size             int64
	SHA256           string
	CreatedAt        time.Time
	BlockedAt        time.Time
	PurgeState       string
	SourceSessionID  string
	SourceArtifactID string
	SourceEffectID   string
}

// Blocked reports whether the artifact has been read-blocked or purged.
func (m *ArtifactMeta) Blocked() bool {
	return m != nil && (!m.BlockedAt.IsZero() || m.PurgeState == ArtifactPurgeBlocked || m.PurgeState == ArtifactPurgePurged)
}

// Block returns a v1.ContentBlock referencing this managed artifact.
func (m *ArtifactMeta) Block() *v1.ContentBlock {
	var size uint64
	if m.Size > 0 {
		size = uint64(m.Size)
	}
	return &v1.ContentBlock{Kind: &v1.ContentBlock_Media{Media: &v1.Media{
		Uri: ArtifactURIScheme + m.ID, MimeType: m.MimeType, Name: m.Name, Size: size,
	}}}
}

// ArtifactMetaStore persists artifact metadata and session read-blocking state.
type ArtifactMetaStore interface {
	Create(ctx context.Context, m *ArtifactMeta) error
	Get(ctx context.Context, sessionID, id string) (*ArtifactMeta, error)
	Lookup(ctx context.Context, id string) (*ArtifactMeta, error)
	List(ctx context.Context, sessionID string) ([]*ArtifactMeta, error)
	BlockSession(ctx context.Context, sessionID string, at time.Time) error
	Delete(ctx context.Context, sessionID, id string) error
}

// SnapshotStore persists optional session projection snapshot caches (never a source of truth).
type SnapshotStore interface {
	Get(ctx context.Context, sessionID string) (*v1.SessionSnapshot, error)
	Put(ctx context.Context, snap *v1.SessionSnapshot) error
	Delete(ctx context.Context, sessionID string) error
}

// InputAcceptance records an idempotent input_id acceptance derived from the EventLog.
type InputAcceptance struct {
	SessionID      string
	InputID        string
	EventID        string
	ExecID         string
	Kind           string
	AnsweredCallID string
	AcceptedSeq    uint64
	CausalRootSeq  uint64
	CreatedAt      time.Time
}

// InputIndexState tracks the derived input acceptance watermark for a session.
type InputIndexState struct {
	IndexedThroughSeq uint64
	CurrentExecID     string
	CurrentExecSeq    uint64
	UpdatedAt         time.Time
}

// InputIndexStore persists the derived per-session input_id index maintained
// atomically by EventLog.Append / SessionTx.
type InputIndexStore interface {
	Lookup(ctx context.Context, sid, inputID string, throughSeq uint64) ([]InputAcceptance, error)
	State(ctx context.Context, sid string) (InputIndexState, error)
	BackfillPage(ctx context.Context, sid string, after uint64, events []*v1.Event) error
	DeleteSession(ctx context.Context, sid string) error
	HasSession(ctx context.Context, sid string) (bool, error)
}

// InteractionRecord holds the derived lifecycle positions of a v1 interaction.
type InteractionRecord struct {
	ID             string
	ExecID         string
	Kind           string
	SourceExecID   string
	Version        uint64
	ResponderScope []string
	Deadline       time.Time
	OpenedSeq      uint64
	RespondedSeq   uint64
	InvalidatedSeq uint64
	ResponseID     string
	ResponseDigest string
}

// At trims monotonically appended interaction state to the caller's read watermark.
func (r InteractionRecord) At(through uint64) InteractionRecord {
	if r.OpenedSeq > through {
		return InteractionRecord{}
	}
	if r.RespondedSeq > through {
		r.RespondedSeq, r.ResponseID, r.ResponseDigest = 0, "", ""
	}
	if r.InvalidatedSeq > through {
		r.InvalidatedSeq = 0
	}
	if len(r.ResponderScope) == 0 {
		r.ResponderScope = nil
	}
	return r
}

// InteractionIndexStore persists the derived per-session human-in-the-loop
// interaction index maintained atomically by EventLog.Append / SessionTx.
type InteractionIndexStore interface {
	Lookup(ctx context.Context, sid, id string, through uint64) (InteractionRecord, error)
	Watermark(ctx context.Context, sid string) (uint64, error)
	BackfillPage(ctx context.Context, sid string, after uint64, events []*v1.Event) error
	DeleteSession(ctx context.Context, sid string) error
	HasSession(ctx context.Context, sid string) (bool, error)
}
