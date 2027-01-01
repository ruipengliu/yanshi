"""Cross-language golden vector tests for adapter JWKS, data labels, and digest bindings."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from yanshi import (
    AdapterAuthError,
    compute_data_labels_sha256,
    compute_digest_binding,
    compute_keyset_sha256,
)

VECTORS = json.loads((Path(__file__).resolve().parents[3] / "testdata/adapter/vectors.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize("tc", VECTORS["keysets"], ids=lambda tc: tc["name"])
def test_keyset_vectors(tc: dict) -> None:
    if tc.get("reject"):
        with pytest.raises(AdapterAuthError):
            compute_keyset_sha256(tc["jwks"])
        return
    assert compute_keyset_sha256(tc["jwks"]) == tc["keyset_sha256"]


@pytest.mark.parametrize("tc", VECTORS["data_labels"], ids=lambda tc: tc["name"])
def test_data_labels_vectors(tc: dict) -> None:
    if tc.get("reject"):
        with pytest.raises(AdapterAuthError):
            compute_data_labels_sha256(tc["labels"])
        return
    assert compute_data_labels_sha256(tc["labels"]) == tc["sha256"]


@pytest.mark.parametrize("tc", VECTORS["digest_bindings"], ids=lambda tc: tc["name"])
def test_digest_binding_vectors(tc: dict) -> None:
    cmd: dict = {
        "sessionId": tc["session_id"],
        "recipient": tc["recipient"],
    }
    if tc["requires_prepare"]:
        cmd["prepared"] = {
            "resourceVersion": tc["resource_version"],
            "immutableCommand": tc["immutable_command_b64"],
            "displayManifestJcs": tc["display_manifest_jcs_b64"],
            "safetyProjection": tc["safety_projection"],
        }
    else:
        cmd["json"] = {
            "paramsJson": tc["params_json_b64"],
            "safetyProjection": tc["safety_projection"],
        }

    if tc.get("reject"):
        with pytest.raises(AdapterAuthError):
            compute_digest_binding(
                cmd,
                tc["requires_prepare"],
                session_id=tc["session_id"],
                effect_id=tc["effect_id"],
                capability_id=tc["capability_id"],
                recipient=tc["recipient"],
            )
        return

    params_sha, proj_sha = compute_digest_binding(
        cmd,
        tc["requires_prepare"],
        session_id=tc["session_id"],
        effect_id=tc["effect_id"],
        capability_id=tc["capability_id"],
        recipient=tc["recipient"],
    )
    assert params_sha == tc["params_sha256"]
    assert proj_sha == tc["projection_sha256"]
