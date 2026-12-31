# Example 02 · Recover a transfer after a lost receipt

Run from the repository root with Go 1.27.1 or later.

```bash
go test -count=1 -v ./examples/02-controlled-approval-go -run '^TestControlledApprovalWorkflow$/^crash$'
```

To run just the application logic, use `make test-public-example`. It copies
[transfer.go](transfer.go) and [its test](transfer_test.go) into a temporary Go
module with workspace resolution disabled. The example uses the local public API
and SDK modules and a simulated recovery request. The full workflow above also
exercises approval, dispatch and reconciliation against the kernel.

1. Submit the same input twice with a saved `input_id`. The second receipt points to the first execution. Query the acceptance index.
2. Propose a high-risk transfer and wait. The kernel assigns an `effect_id`. Verify that dispatch is blocked until the scripted human decision.
3. The simulated bank records a debit, then cancels the worker context before returning a receipt. The kernel still sees PENDING and cannot resume the decision.
4. Rebuild the kernel over the surviving stores. Advance the fake clock and run the reconciler. The bank supports `POLL_BY_EFFECT_ID` and has no retry deduplication. A second dispatch would debit again. The test asserts one lookup and one debit.
5. Check both the successful outcome and the complete receipt before proposing the reply. Deliver the output, verify continuity through the log head and render the same redacted tree as `yanshi inspect`.

The worker interruption is injected in process. The stores are in memory and no bank is contacted.
The test trace records the fault and poll. The event tree shows recorded evidence and sequence coverage. A dispatch alone cannot establish settlement.

Run `go test -race -v ./examples/02-controlled-approval-go/...` for direct approval, denial and oversized receipts too.
When `inline_omitted` is set, the result retains an artifact reference for verification. The example withholds confirmation and avoids resubmission.

Run the same interruption with recovery delayed until the reconciliation deadline.

```sh
go test -count=1 -v ./examples/02-controlled-approval-go -run '^TestControlledApprovalWorkflow$/^expired$'
```

The bank has debited the account. The worker wakes too late to query the receipt.
Two reconciliation passes must produce one UNKNOWN fact, one debit and no confirmation.
Check the original transaction before deciding how to proceed.
