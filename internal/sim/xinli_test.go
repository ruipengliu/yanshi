package sim

import "testing"

func TestXinliBusinessWithFaults(t *testing.T) {
	list := seedList()
	if *seed == 0 {
		list = list[:max(len(list)/5, 1)]
	}
	total := parallelSeeds(t, list, func(t *testing.T, s uint64) Stats { return run(t, s, Options{Faults: true, Xinli: true}).Stats })
	requireCoverage(t, total, "XinliCalls", "XinliReplays", "XinliRestarts", "XinliFaultsBefore", "XinliFaultsAfter")
}
