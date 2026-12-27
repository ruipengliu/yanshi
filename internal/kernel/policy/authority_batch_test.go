package policy_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
)

type sourceReader func(context.Context, string, string, []summary.SourceVersion) (bool, string, error)

func (f sourceReader) CheckAuthoritative(ctx context.Context, line, user string, refs []summary.SourceVersion) (bool, string, error) {
	return f(ctx, line, user, refs)
}

func TestMemoryGrantKeepsOriginalSource(t *testing.T) {
	req := policy.DisclosureRequest{
		Exit: policy.ExitReplyArtifact, Local: true, BusinessLine: "reader", EndUser: "u", Destination: "u",
		TaintContext: policy.TaintContext{
			Labels:  []string{"origin:bl:owner"},
			Sources: []policy.SourceRef{{BusinessLine: "owner", Kind: "memory", ID: "m", Epoch: 17, VersionRef: "reader"}},
		},
	}
	var checked int
	e := &policy.Evaluator{
		Revocations: sourceReader(func(_ context.Context, _, _ string, refs []summary.SourceVersion) (bool, string, error) {
			clear(refs)
			return false, "", nil
		}),
		CheckMemorySource: func(_ context.Context, line, user string, ref summary.SourceVersion) (bool, string, error) {
			checked++
			if line != "owner" || user != "u" || ref != (summary.SourceVersion{Kind: "memory", ID: "m", Epoch: 17, VersionRef: "reader"}) {
				t.Fatalf("memory authority got a changed binding")
			}
			return true, "revoked", nil
		},
	}
	d, err := e.AuthorizeDisclosure(t.Context(), req)
	if !errors.Is(err, policy.ErrWithdrawn) || d.Decision != policy.Deny || checked != 1 {
		t.Fatalf("decision=%v memory checks=%d err=%v", d.Decision, checked, err)
	}
}

func TestAuthorityBatchesKeepOrderAndVersions(t *testing.T) {
	in := []policy.SourceRef{
		{BusinessLine: "b", Kind: "input", ID: "a", Epoch: 2, VersionRef: "v"},
		{BusinessLine: "a", Kind: "input", ID: "b", Epoch: 1},
		{Kind: "input", ID: "c"},
		{BusinessLine: "b", Kind: "input", ID: "a", Epoch: 1},
		{BusinessLine: "b", Kind: "input", ID: "a", Epoch: 2, VersionRef: "v"},
		{BusinessLine: "b", Kind: "input", ID: "a", Epoch: 2, VersionRef: "a"},
	}
	want := slices.Clone(in)
	req := policy.DisclosureRequest{Exit: policy.ExitReplyArtifact, Local: true, BusinessLine: "b", EndUser: "u", Destination: "u", TaintContext: policy.TaintContext{Sources: in}}
	var lines []string
	e := &policy.Evaluator{Revocations: sourceReader(func(_ context.Context, line, user string, refs []summary.SourceVersion) (bool, string, error) {
		lines = append(lines, line)
		expected := []summary.SourceVersion{{Kind: "input", ID: "b", Epoch: 1}}
		if line == "b" {
			expected = []summary.SourceVersion{{Kind: "input", ID: "c"}, {Kind: "input", ID: "a", Epoch: 1}, {Kind: "input", ID: "a", Epoch: 2, VersionRef: "a"}, {Kind: "input", ID: "a", Epoch: 2, VersionRef: "v"}}
		}
		if !slices.Equal(refs, expected) || user != "u" {
			t.Fatalf("wrong references for line %q", line)
		}
		clear(refs)
		return false, "", nil
	})}
	if d, err := e.AuthorizeDisclosure(t.Context(), req); err != nil || d.Decision != policy.Allow || !slices.Equal(lines, []string{"b", "a"}) || !slices.Equal(in, want) {
		t.Fatalf("decision=%v lines=%v err=%v", d.Decision, lines, err)
	}
}

func BenchmarkAuthorizationBySourceCount(b *testing.B) {
	for _, n := range []int{1, 64, 512, 2048} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			benchmarkAuthorization(b, n)
		})
	}
}

func benchmarkAuthorization(b *testing.B, n int) {
	src := make([]policy.SourceRef, n)
	for i := range src {
		src[i] = policy.SourceRef{Kind: "input", ID: fmt.Sprintf("%08d", i)}
	}
	req := policy.DisclosureRequest{Exit: policy.ExitReplyArtifact, Local: true, BusinessLine: "b", EndUser: "u", Destination: "u", TaintContext: policy.TaintContext{Sources: src}}
	e := &policy.Evaluator{Revocations: sourceReader(func(_ context.Context, _, _ string, refs []summary.SourceVersion) (bool, string, error) {
		if len(refs) != n {
			b.Fatal("missing source references")
		}
		return false, "", nil
	})}
	b.ReportAllocs()
	for b.Loop() {
		if d, err := e.AuthorizeDisclosure(b.Context(), req); err != nil || d.Decision != policy.Allow {
			b.Fatal(err)
		}
	}
}

func TestAuthorityBatchMemory(t *testing.T) {
	if os.Getenv("YANSHI_BENCH_GATE") != "1" {
		t.Skip("run via make bench-gate")
	}
	// 512 条已规范化的来源需要一份独立的权威查询参数，不应在每个边界重新复制历史。
	const maxBytes = 64 << 10
	n := testing.Benchmark(func(b *testing.B) { benchmarkAuthorization(b, 512) }).AllocedBytesPerOp()
	if n == 0 || n > maxBytes {
		t.Fatalf("disclosure check allocated %d bytes/op, budget %d", n, maxBytes)
	}
	t.Logf("disclosure check: %d bytes/op", n)
}
