package policy_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"sync/atomic"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
)

func buildAuthorityBatchRequest(uniqueCount int) policy.DisclosureRequest {
	refs := make([]string, 0, uniqueCount*2)
	for i := uniqueCount - 1; i >= 0; i-- {
		id := fmt.Sprintf("%sart_v1_%04d", artifact.Scheme, i)
		refs = append(refs, id, id)
	}
	return policy.DisclosureRequest{
		BusinessLine:   "bench",
		EndUser:        "u1",
		SessionID:      "ses_bench",
		Exit:           policy.ExitExternalLoop,
		Destination:    "bench/agent",
		AllowUntrusted: true,
		AllowedLabels:  []string{policy.UntrustedExternal},
		ArtifactRefs:   refs,
		TaintContext: policy.TaintContext{
			Provenance: v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED,
			Labels:     []string{policy.UntrustedExternal},
		},
	}
}

func TestAuthorityBatchMemory(t *testing.T) {
	if os.Getenv("YANSHI_BENCH_GATE") != "1" {
		t.Skip("run via make bench-gate")
	}

	const uniqueRefs = 256
	req := buildAuthorityBatchRequest(uniqueRefs)
	origOrder := slices.Clone(req.ArtifactRefs)

	metas := make(map[string]*artifact.Meta, uniqueRefs)
	for i := range uniqueRefs {
		id := fmt.Sprintf("art_v1_%04d", i)
		metas[id] = &artifact.Meta{ID: id, SessionID: "ses_bench"}
	}
	var calls atomic.Int64
	ev := &policy.Evaluator{
		ArtifactBlocked: func(_ context.Context, _, id string) (*artifact.Meta, error) {
			calls.Add(1)
			m, ok := metas[id]
			if !ok {
				return nil, artifact.ErrNotFound
			}
			return m, nil
		},
	}
	dec, err := ev.AuthorizeDisclosure(t.Context(), req)
	if err != nil || dec.Decision != policy.Allow {
		t.Fatalf("AuthorizeDisclosure = (%+v, %v), want Allow", dec, err)
	}
	if got := calls.Load(); got != uniqueRefs {
		t.Fatalf("ArtifactBlocked calls = %d for %d unique refs (%d total), want %d", got, uniqueRefs, len(req.ArtifactRefs), uniqueRefs)
	}
	if !slices.Equal(req.ArtifactRefs, origOrder) {
		t.Fatal("AuthorizeDisclosure mutated caller req.ArtifactRefs slice")
	}

	ctx := t.Context()
	res := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ev.AuthorizeDisclosure(ctx, req); err != nil {
				b.Fatal(err)
			}
		}
	})
	const maxBytesPerOp = 64 << 10
	gotBytes := res.AllocedBytesPerOp()
	t.Logf("AuthorityBatch(512 refs / 256 unique): %d B/op, %d allocs/op", gotBytes, res.AllocsPerOp())
	if gotBytes <= 0 || gotBytes > maxBytesPerOp {
		t.Fatalf("AuthorityBatch alloc bytes/op = %d, want in (0, %d]", gotBytes, maxBytesPerOp)
	}
}
