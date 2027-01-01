"""Durable multi-step approval and recovery workflow built on Yanshi's L2 Workflow."""

from __future__ import annotations

from yanshi import EffectTarget, StepContext, Workflow

workflow = Workflow(biz_version="v1", biz_state_version="transfer-v1")


@workflow.step("propose_transfer")
async def propose_transfer(ctx: StepContext) -> None:
    await ctx.send_draft("Submitting transfer for approval... ")
    version = ctx.capability_version("transfer") or "v1"
    intent_id = ctx.capability(
        "debit",
        "transfer",
        version,
        EffectTarget(
            recipient="bank",
            resource="acct-dst",
            texts=(f"Transfer request: {ctx.last_user_text()}",),
        ),
        {"amount": "500", "note": ctx.last_user_text()},
    )
    ctx.set("debit_intent", intent_id)
    ctx.wait_effects()


@workflow.step("settle")
def settle(ctx: StepContext) -> None:
    intent_id = ctx.get("debit_intent")
    outcome = ctx.effect_outcome(intent_id)
    if outcome is None or outcome.unknown or outcome.conflicted_review:
        ctx.reply("Transfer status is UNKNOWN; verify bank ledger manually before retrying.")
        ctx.done()
        return
    if outcome.failed_confirmed:
        ctx.reply("Transfer was confirmed failed; no funds were debited.")
        ctx.fail("transfer_failed_confirmed")
        return
    body = ctx.successful_inline_result(intent_id)
    if body and body.get("content"):
        ctx.reply("Transfer settled and verified.")
        ctx.done()
        return
    ctx.reply("Transfer succeeded without inline body; verify receipt before continuing.")
    ctx.done()


app = workflow.asgi()
