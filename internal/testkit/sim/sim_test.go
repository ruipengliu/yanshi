package sim

import (
	"flag"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

var (
	seeds = flag.Int("sim.seeds", 300, "number of seeds to simulate")
	seed  = flag.Uint64("sim.seed", 0, "run only this seed (0 = all)")
)

func run(t *testing.T, s uint64, opts Options) *World {
	t.Helper()
	opts.Seed = s
	if opts.Workers == 0 {
		opts.Workers = 3
	}
	if opts.Sessions == 0 {
		opts.Sessions = 3
	}
	if opts.Ticks == 0 {
		opts.Ticks = 400
	}
	w, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Run(); err != nil {
		tail := w.Trace
		if len(tail) > 40 {
			tail = tail[len(tail)-40:]
		}
		top, _, _ := strings.Cut(t.Name(), "/")
		t.Fatalf("seed %d: %v\nreproduce: go test ./internal/testkit/sim -run '^%s$' -sim.seed=%d\nlast steps:\n%s",
			s, err, top, s, strings.Join(tail, "\n"))
	}
	w.CollectStats()
	return w
}

func seedList() []uint64 {
	if *seed != 0 {
		return []uint64{*seed}
	}
	out := make([]uint64, *seeds)
	for i := range out {
		out[i] = uint64(i + 1)
	}
	return out
}

func parallelSeeds(t *testing.T, list []uint64, each func(t *testing.T, s uint64) Stats) Stats {
	t.Helper()
	var (
		mu     sync.Mutex
		total  Stats
		next   atomic.Int64
		failed atomic.Bool
	)
	groups := min(runtime.GOMAXPROCS(0), len(list))
	ok := t.Run("seeds", func(t *testing.T) {
		for g := range groups {
			t.Run(fmt.Sprintf("g%d", g), func(t *testing.T) {
				t.Parallel()
				defer func() {
					if t.Failed() {
						failed.Store(true)
					}
				}()
				var sum Stats
				for !failed.Load() {
					i := int(next.Add(1)) - 1
					if i >= len(list) {
						break
					}
					sum.add(each(t, list[i]))
				}
				mu.Lock()
				total.add(sum)
				mu.Unlock()
			})
		}
	})
	if !ok {
		t.FailNow()
	}
	return total
}

func (s *Stats) add(o Stats) {
	a, b := reflect.ValueOf(s).Elem(), reflect.ValueOf(o)
	for i := range a.NumField() {
		a.Field(i).SetInt(a.Field(i).Int() + b.Field(i).Int())
	}
}

func requireCoverage(t *testing.T, total Stats, names ...string) {
	t.Helper()
	t.Logf("coverage: %+v", total)
	if *seed != 0 {
		return
	}
	v := reflect.ValueOf(total)
	for _, name := range names {
		if v.FieldByName(name).Int() == 0 {
			t.Errorf("simulation never exercised %s", name)
		}
	}
}

func TestSimulationWithFaults(t *testing.T) {
	t.Parallel()
	total := parallelSeeds(t, seedList(), func(t *testing.T, s uint64) Stats {
		return run(t, s, Options{Faults: true, KeyedCreates: true}).Stats
	})
	requireCoverage(t, total,
		"Executions", "ProposalsAccepted", "LocalCapabilities", "Interactions", "InteractionResponses",
		"Delegations", "Closes", "Deletions", "DeletionsCompleted", "DeletedSessionVersionsChecked",
		"StoreFaults", "WakeFaults", "UncertainRetries", "DeciderFaults", "Crashes",
		"GracefulStops", "Handoffs", "DuplicateInputs", "PresenceWrites",
		"CreateRepliesLost", "CreateReplays", "CreateDeletionRaces", "CreateEndUserDeletionRaces",
		"OutboxReads", "OutboxConsumed", "OutboxSessionClosed", "OutboxSessionDeleted",
	)
}

func TestLongRunsWithFaults(t *testing.T) {
	t.Parallel()
	list := seedList()
	if *seed == 0 {
		list = list[:max(len(list)/5, 1)]
	}
	total := parallelSeeds(t, list, func(t *testing.T, s uint64) Stats {
		return run(t, s, Options{Faults: true, LongRuns: true, Sessions: 2, Ticks: 600}).Stats
	})
	requireCoverage(t, total, "Executions", "ProposalsAccepted", "LocalCapabilities", "Handoffs")
}

func TestSimulationWithoutFaultsNeverFails(t *testing.T) {
	t.Parallel()
	total := parallelSeeds(t, seedList(), func(t *testing.T, s uint64) Stats {
		st := run(t, s, Options{}).Stats
		if st.Failed != 0 || st.DeciderFaults != 0 {
			t.Fatalf("seed %d: fault-free run had failures: %+v", s, st)
		}
		return st
	})
	requireCoverage(t, total, "Executions", "ProposalsAccepted")
}

func TestSimulationIsDeterministic(t *testing.T) {
	checkSimulationDeterminism(t, func(s uint64) Options {
		return Options{Faults: true, LongRuns: s == 7, KeyedCreates: true}
	})
}

func TestScheduleSimulationIsDeterministic(t *testing.T) {
	checkSimulationDeterminism(t, func(s uint64) Options {
		return Options{Faults: true, LongRuns: s == 7, Schedules: true}
	})
}

func checkSimulationDeterminism(t *testing.T, options func(s uint64) Options) {
	seeds := []uint64{1, 7, 42}
	prints := make([][2]string, len(seeds))
	ok := t.Run("worlds", func(t *testing.T) {
		for i, s := range seeds {
			for j := range prints[i] {
				t.Run(fmt.Sprintf("seed%d-%d", s, j), func(t *testing.T) {
					t.Parallel()
					prints[i][j] = run(t, s, options(s)).Fingerprint()
				})
			}
		}
	})
	if !ok {
		t.FailNow()
	}
	for i, s := range seeds {
		if prints[i][0] != prints[i][1] {
			t.Fatalf("seed %d produced different logs", s)
		}
	}
}
