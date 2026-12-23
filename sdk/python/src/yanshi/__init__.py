"""Async pure-L0 Python SDK for Yanshi v2.

Provides:
- ``@tool`` decorator with JSON Schema inference and RFC 8785 JCS ``params_sha256`` binding.
- ``DeciderApp`` ASGI server implementing ``POST /negotiate`` and ``POST /decide`` (unary JSON & streaming NDJSON).
- Intent builders (``output_intent``, ``capability_intent``, ``interaction_intent``, ``child_execution_intent``).
- ``ModelGatewayClient`` targeting ``/v2/model/chat/completions`` with ``step_token`` and W3C ``traceparent`` propagation.
"""

from .decider import DecideContext, DeciderApp, DraftStream, ProposalBuilder
from .modelgw import ModelGatewayClient
from .tools import (
    ToolSpec,
    capability_intent,
    child_execution_intent,
    interaction_intent,
    jcs_sha256,
    output_intent,
    tool,
)

__all__ = [
    "DecideContext",
    "DeciderApp",
    "DraftStream",
    "ModelGatewayClient",
    "ProposalBuilder",
    "ToolSpec",
    "capability_intent",
    "child_execution_intent",
    "interaction_intent",
    "jcs_sha256",
    "output_intent",
    "tool",
]

__version__ = "0.2.0"
