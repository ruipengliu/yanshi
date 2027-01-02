# Yanshi Go SDK

From the repository root, run `go test ./sdk/go/kernel` or `make check-modules`. Import
`github.com/ruipengliu/yanshi/sdk/go/kernel` in a workspace consumer.

## Session client

Use `kernel.Client` for the HTTP gateway and `kernel.NewAgentClient(client, targetID)` for request/reply over SSE.

```go
key := kernel.NewInputID() // Persist before sending.
receipt, err := client.SubmitInput(ctx, sessionID, kernel.SubmitInputRequest{
    Text:    text,
    InputID: key,
})
```

On an ambiguous result, use a fresh context with `client.GetInputStatus(ctx, sessionID, key)`.
A hit identifies the execution and acceptance sequence. A miss only covers events through `AsOfSeq`.
Retry the same input with its original key. Leaving `InputID` empty submits an unkeyed input.
`kernel.IsStatus(err, "conflict", "input_accepted_more_than_once")` matches a structured rejection even through wrapping.
Pass an empty reason for code-only matching.

## Decider

```go
decider := kernel.SimpleDecider(func(ctx context.Context, text string, draft kernel.DraftWriter) (string, error) {
    return "Received", nil
})
handler := decider.Handler()
```

Mount the handler on an HTTP server. It serves negotiation and decision requests, proposing a single output and DONE.
Use `orchestrator.Workflow` for multi-step durable state, automatic `exact_snapshot` spillover, `effect_id` receipt binding, and explicit five-state `EffectOutcome` (`Pending` / `Succeeded` / `FailedConfirmed` / `Unknown` / `ConflictedReview`) checks.
Use `kernel.DeciderHandler`, `kernel.NewProposal`, `kernel.DefineCapability`, `kernel.LatestEffectOutcome`, and `kernel.MatchEffectOutcome` for direct control over barriers, typed projections, and exhaustive five-state outcome handling.

## Publishing the two modules

The checkout pins the API to `v0.0.0` with a local `replace` in [go.mod](go.mod).
This supports standalone checks with `GOWORK=off`. Downstream consumers ignore dependency replacements.
Publish the API first with a subdirectory tag such as `api/v0.2.0`.
In the SDK release revision, require the published API version (e.g. `v0.2.0`), remove the local
`replace`, run `GOWORK=off go mod tidy` in the SDK module, then run `make check-modules` at the root.
Tag the SDK separately, e.g. **sdk/go/v0.2.0**. After publication, consumers can run
`go get github.com/ruipengliu/yanshi/sdk/go@v0.2.0` for that example release. These versions are illustrative.
