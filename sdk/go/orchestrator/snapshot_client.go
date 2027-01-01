package orchestrator

import "github.com/ruipengliu/yanshi/sdk/go/kernel"

// MaxSnapshotArtifactBytes is the maximum size allowed for spilled exact snapshot artifacts.
const MaxSnapshotArtifactBytes = kernel.MaxSnapshotArtifactBytes

// SnapshotCallOptions, SnapshotError, SnapshotClient, and SnapshotArtifactStore are
// aliased from sdk/go/kernel for full backward compatibility.
type (
	SnapshotCallOptions   = kernel.SnapshotCallOptions
	SnapshotError         = kernel.SnapshotError
	SnapshotClient        = kernel.SnapshotClient
	SnapshotArtifactStore = kernel.SnapshotArtifactStore
)
