// Package traceval runs real Yanshi kernel executions (in-memory, PostgreSQL,
// and deterministic simulation) and validates their concrete state transitions
// against the repository's TLA+ specifications under docs/specs/.
//
// Pass -trace.export=<dir> to emit pure-TLA+ trace modules consumed directly by
// scripts/check-trace-specs.sh with the pinned TLC model checker.
package traceval

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

var traceExportDir = flag.String("trace.export", "", "export TLA+ trace data modules to this directory for TLC trace validation")

func tlaBool(v bool) string {
	if v {
		return "TRUE"
	}
	return "FALSE"
}

func tlaStr(v string) string {
	return strconv.Quote(v)
}

func tlaIntSet(vals []int) string {
	sorted := slices.Clone(vals)
	slices.Sort(sorted)
	sorted = slices.Compact(sorted)
	parts := make([]string, len(sorted))
	for i, v := range sorted {
		parts[i] = strconv.Itoa(v)
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

func tlaIntSeq(vals []int) string {
	parts := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = strconv.Itoa(v)
	}
	return "<<" + strings.Join(parts, ", ") + ">>"
}

func tlaStrSeq(vals []string) string {
	parts := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = tlaStr(v)
	}
	return "<<" + strings.Join(parts, ", ") + ">>"
}

type tlaField struct {
	key string
	val string
}

func tlaRecord(fields ...tlaField) string {
	parts := make([]string, len(fields))
	for i, f := range fields {
		parts[i] = f.key + " |-> " + f.val
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func writeTraceModule(t *testing.T, moduleName string, records []string) {
	t.Helper()
	dir := strings.TrimSpace(*traceExportDir)
	if dir == "" {
		return
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "---- MODULE %s ----\n", moduleName)
	b.WriteString("EXTENDS Naturals, Sequences\n\n")
	b.WriteString("Trace == <<\n")
	for i, rec := range records {
		b.WriteString("    ")
		b.WriteString(rec)
		if i < len(records)-1 {
			b.WriteByte(',')
		}
		b.WriteByte('\n')
	}
	b.WriteString(">>\n")
	b.WriteString("====\n")

	outPath := filepath.Join(dir, moduleName+".tla")
	if err := os.WriteFile(outPath, []byte(b.String()), 0o600); err != nil {
		t.Fatalf("write %s: %v", outPath, err)
	}
	t.Logf("exported %d trace step(s) to %s", len(records), outPath)
}
