package sim

import (
	"fmt"
	"testing"
)

func TestArchiveSimulationWithFaults(t *testing.T) {
	var totalCompactions, totalFaults, totalDeletes int
	for seed := uint64(1); seed <= 6; seed++ {
		w, err := New(Options{
			Seed:         seed * 17,
			Workers:      3,
			Sessions:     3,
			Ticks:        320,
			Faults:       true,
			Archives:     true,
			Redo:         seed%2 == 0,
			Effects:      seed%3 == 0,
			KeyedCreates: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Run(); err != nil {
			t.Fatalf("seed %d: %v", seed*17, err)
		}
		w.CollectStats()
		totalCompactions += w.Stats.ArchiveCompactions
		totalFaults += w.Stats.ArchiveFaults
		totalDeletes += w.Stats.ArchiveDeletes
	}
	if totalCompactions == 0 {
		t.Fatalf("archive simulation produced 0 compactions")
	}
	if totalFaults == 0 {
		t.Fatalf("archive simulation injected 0 archive blob faults")
	}
	t.Logf("archive sim: compactions=%d faults=%d deletes=%d", totalCompactions, totalFaults, totalDeletes)
}

func TestArchiveSimulationIsDeterministic(t *testing.T) {
	t.Parallel()
	for _, seed := range []uint64{5, 10, 42} {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			t.Parallel()
			run := func() string {
				w, err := New(Options{
					Seed:         seed,
					Workers:      3,
					Sessions:     3,
					Ticks:        280,
					Faults:       true,
					Archives:     true,
					Redo:         true,
					KeyedCreates: true,
				})
				if err != nil {
					t.Fatal(err)
				}
				if err := w.Run(); err != nil {
					t.Fatal(err)
				}
				return w.Fingerprint()
			}
			a, b := run(), run()
			if a != b {
				t.Fatalf("seed %d: archive simulation not deterministic: %s != %s", seed, a, b)
			}
		})
	}
}
