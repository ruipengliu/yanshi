"""Async pure-L0 Python SDK for Yanshi v1.

Provides:
- ``@tool`` decorator with JSON Schema inference and RFC 8785 JCS ``params_sha256`` binding.
- ``DeciderApp`` ASGI server implementing ``POST /negotiate`` and ``POST /decide`` (unary JSON & streaming NDJSON).
- Intent builders (``output_intent``, ``capability_intent``, ``interaction_intent``, ``child_execution_intent``).
- ``SnapshotClient`` targeting ``/v1/snapshots`` with ``step_token`` and W3C ``traceparent`` propagation.
- ``KernelClient``, ``ArtifactClient``, ``OutboxClient``, and ``AdapterApp`` for the v1 HTTP control plane.
- Strict v1 wire helpers (``load_json``, ``decode_message``) and RFC 8785 JCS canonicalization (``canonicalize_json``).
"""

from .adapter import (
    AdapterAuthError,
    ApprovalExpiredError,
    ControlledDecision,
    ControlledExpectation,
    DispatchDeadlineError,
    ExecutionDeniedError,
    HTTPExecutionChecker,
    HTTPJWKSVerifier,
    InvalidBindingError,
    InvalidTokenError,
    JWKSVerifier,
    MemoryReceiptDeduper,
    ProofGuard,
    ReceiptDeduper,
    ReplayConflictError,
    TokenLifetime,
    compute_data_labels_sha256,
    compute_digest_binding,
    compute_keyset_sha256,
)
try:
    from .adapter_http import AdapterApp
except ImportError:  # pragma: no cover - optional ASGI server dependency
    AdapterApp = None  # type: ignore[assignment,misc]
from .artifacts import (
    ArtifactClient,
    ArtifactDownload,
    ArtifactError,
    ArtifactIntegrityError,
    ArtifactMeta,
)
from .client import (
    KernelClient,
    KernelError,
    KernelStatusError,
    KernelTransportError,
    is_status,
    new_input_id,
)
try:
    from .decider import DecideContext, DeciderApp, DraftStream, ProposalBuilder
except ImportError:  # pragma: no cover - optional ASGI server dependency
    DecideContext = DeciderApp = DraftStream = ProposalBuilder = None  # type: ignore[assignment,misc]
from .jcs import canonicalize_json
from .node import (
    DEFAULT_NODE_LEDGER_RETENTION_SECONDS,
    NODE_SDK_VERSION,
    MemoryNodeLedger,
    NodeClient,
    NodeControlledConfig,
    NodeFailedConfirmedError,
    NodeInvocationContext,
    NodeLedger,
    NodeLedgerRecord,
)
from .outbox import (
    AsyncOutboxClient,
    AsyncOutboxConsumer,
    MemoryCheckpointStore,
    OutboxClient,
    OutboxConsumer,
    OutboxDeletedError,
    OutboxEpochError,
    OutboxError,
    OutboxExpiredError,
    OutboxPartitionError,
    OutboxRecovery,
)
try:
    from .simple import SimpleAgent, latest_user_text
except ImportError:  # pragma: no cover - optional ASGI server dependency
    SimpleAgent = latest_user_text = None  # type: ignore[assignment,misc]
from .snapshots import SnapshotClient, SnapshotError
from .tools import (
    ToolSpec,
    capability_intent,
    child_execution_intent,
    interaction_intent,
    jcs_sha256,
    output_intent,
    tool,
)
from .wire import decode_message, load_json

__all__ = [
    "DEFAULT_NODE_LEDGER_RETENTION_SECONDS",
    "NODE_SDK_VERSION",
    "AdapterApp",
    "AdapterAuthError",
    "ApprovalExpiredError",
    "ArtifactClient",
    "ArtifactDownload",
    "ArtifactError",
    "ArtifactIntegrityError",
    "ArtifactMeta",
    "AsyncOutboxClient",
    "AsyncOutboxConsumer",
    "ControlledDecision",
    "ControlledExpectation",
    "DecideContext",
    "DeciderApp",
    "DispatchDeadlineError",
    "DraftStream",
    "ExecutionDeniedError",
    "HTTPExecutionChecker",
    "HTTPJWKSVerifier",
    "InvalidBindingError",
    "InvalidTokenError",
    "JWKSVerifier",
    "KernelClient",
    "KernelError",
    "KernelStatusError",
    "KernelTransportError",
    "is_status",
    "new_input_id",
    "MemoryCheckpointStore",
    "MemoryNodeLedger",
    "MemoryReceiptDeduper",
    "NodeClient",
    "NodeControlledConfig",
    "NodeFailedConfirmedError",
    "NodeInvocationContext",
    "NodeLedger",
    "NodeLedgerRecord",
    "OutboxClient",
    "OutboxConsumer",
    "OutboxDeletedError",
    "OutboxEpochError",
    "OutboxError",
    "OutboxExpiredError",
    "OutboxPartitionError",
    "OutboxRecovery",
    "ProofGuard",
    "ProposalBuilder",
    "ReceiptDeduper",
    "ReplayConflictError",
    "SimpleAgent",
    "SnapshotClient",
    "SnapshotError",
    "TokenLifetime",
    "ToolSpec",
    "canonicalize_json",
    "capability_intent",
    "child_execution_intent",
    "compute_data_labels_sha256",
    "compute_digest_binding",
    "compute_keyset_sha256",
    "decode_message",
    "interaction_intent",
    "jcs_sha256",
    "latest_user_text",
    "load_json",
    "output_intent",
    "tool",
]

__version__ = "0.2.0"
