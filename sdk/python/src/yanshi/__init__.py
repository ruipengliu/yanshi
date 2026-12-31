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
)
from .adapter_http import AdapterApp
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
)
from .decider import DecideContext, DeciderApp, DraftStream, ProposalBuilder
from .jcs import canonicalize_json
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
    "MemoryCheckpointStore",
    "MemoryReceiptDeduper",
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
    "SnapshotClient",
    "SnapshotError",
    "TokenLifetime",
    "ToolSpec",
    "canonicalize_json",
    "capability_intent",
    "child_execution_intent",
    "compute_data_labels_sha256",
    "compute_digest_binding",
    "decode_message",
    "interaction_intent",
    "jcs_sha256",
    "load_json",
    "output_intent",
    "tool",
]

__version__ = "0.1.0"
