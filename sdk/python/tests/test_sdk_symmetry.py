"""Symmetry tests for Python SDK shared HTTP helpers and exact_snapshot_spill."""

from __future__ import annotations

import asyncio
import io
import pytest

from yanshi._http import make_no_redirect_opener, read_bounded
from yanshi.decider import MAX_EXACT_SNAPSHOT_BYTES, DecideContext, ProposalBuilder


def _make_ctx() -> DecideContext:
    return DecideContext.from_payload(
        {
            "sessionId": "s1",
            "execId": "e1",
            "bizVersion": "v1",
            "execEpoch": "1",
            "stateRev": "0",
            "factsThrough": "0",
            "consumedSeq": "0",
        }
    )


def test_exact_snapshot_spill_inline_and_uploader() -> None:
    ctx = _make_ctx()
    small = b"a" * MAX_EXACT_SNAPSHOT_BYTES
    inline_prop = ProposalBuilder(ctx).exact_snapshot_spill(small, biz_state_version="v1").done().build()
    assert inline_prop.get("newExactSnapshot")
    assert "newExactSnapshotArtifactRef" not in inline_prop

    captured: list[tuple[str, str, int]] = []

    def uploader(session_id: str, proposal_id: str, data: bytes) -> str:
        captured.append((session_id, proposal_id, len(data)))
        return "artifact://py-big"

    big = b"b" * (MAX_EXACT_SNAPSHOT_BYTES + 1)
    spilled_prop = ProposalBuilder(ctx).exact_snapshot_spill(big, biz_state_version="v1", uploader=uploader).done().build()
    assert spilled_prop.get("newExactSnapshotArtifactRef") == "artifact://py-big"
    assert "newExactSnapshot" not in spilled_prop
    assert captured == [("s1", spilled_prop["proposalId"], MAX_EXACT_SNAPSHOT_BYTES + 1)]


def test_aexact_snapshot_spill_async_uploader() -> None:
    ctx = _make_ctx()

    async def uploader(session_id: str, proposal_id: str, data: bytes) -> str:
        assert session_id == "s1"
        assert proposal_id
        return f"artifact://async-{len(data)}"

    async def run() -> dict[str, object]:
        big = b"c" * (MAX_EXACT_SNAPSHOT_BYTES + 2)
        builder = await ProposalBuilder(ctx).aexact_snapshot_spill(big, biz_state_version="v2", uploader=uploader)
        return builder.done().build()

    prop = asyncio.run(run())
    assert prop["newExactSnapshotArtifactRef"] == f"artifact://async-{MAX_EXACT_SNAPSHOT_BYTES + 2}"


def test_read_bounded_and_no_redirect() -> None:
    assert read_bounded(io.BytesIO(b"hello"), 5) == b"hello"
    with pytest.raises(ValueError, match="byte limit"):
        read_bounded(io.BytesIO(b"hello!"), 5)

    class _FakeResp:
        length = 4

        def read(self, _n: int) -> bytes:
            return b"ab"

    with pytest.raises(ValueError, match="truncated"):
        read_bounded(_FakeResp(), 10, check_length=True)

    opener = make_no_redirect_opener(lambda code: RuntimeError(f"blocked {code}"))
    handler = next(h for h in opener.handlers if hasattr(h, "redirect_request"))
    with pytest.raises(RuntimeError, match="blocked 302"):
        handler.redirect_request(None, None, 302, "Found", {}, "https://evil.example/")
