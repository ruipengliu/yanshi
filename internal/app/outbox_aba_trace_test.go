package app_test

import (
	"os"
	"strings"
	"testing"

	sdk "github.com/ruipengliu/yanshi/sdk/go/outbox"
)

// abaTrace 只投影暂停订阅者与规约中的两条代表性 Session；其余信封与故障在 PG 测试中直接断言。
type abaTrace struct {
	gone              string
	steps             []string
	deletionConfirmed bool
}

func newABATrace(gone string) *abaTrace { return &abaTrace{gone: gone} }

func (a *abaTrace) add(step string) { a.steps = append(a.steps, step) }

func (a *abaTrace) observe(t sdk.Transition) {
	if !t.Partition.Single {
		return
	}
	switch t.Kind {
	case sdk.TookHead:
		a.add(`heads(-1, "new")`)
	case sdk.Recovered:
		a.add(`recover(-1, "new")`)
		if t.Round == 2 && a.deletionConfirmed {
			a.add(`all { assert(c.gone.get("s1")), assert(c.round.get(-1) == 2), stutter }`)
		}
	case sdk.EpochChanged, sdk.CommittedPage:
		a.add(`read(-1, k.nextPos.get(0))`)
	case sdk.ConfirmedDeletion:
		a.deletionConfirmed = a.deletionConfirmed || t.SessionID == a.gone
	}
}

func (a *abaTrace) write(t *testing.T) {
	t.Helper()
	if !a.deletionConfirmed {
		t.Fatal("Go trace did not record per-ID deletion confirmation")
	}
	if path := os.Getenv("YANSHI_OUTBOX_A5_TRACE"); path != "" {
		var trace strings.Builder
		trace.WriteString(`module sdk_aba_trace {
  import slot_migration(MUTANT = "none", IDENTITY_CHECK = false, RETIRE = true, B_HOME = 0).* from "../slot_migration"

  run sdkABATest =
    initFrom(Map(0 -> "heads", 1 -> "heads")).then(startSingle)
`)
		for _, step := range a.steps {
			trace.WriteString("      .then(" + step + ")\n")
		}
		trace.WriteString(`      .then(all {
        assert(k.listed == Set(0)),
        assert(m.count == 2),
        assert(settled),
        assert(c.gone.get("s1")),
        assert(not(c.reason.get("s1"))),
        assert(c.seq.get("s2") == 2),
        assert(allInvariants),
        stutter,
      })
}
`)
		if err := os.WriteFile(path, []byte(trace.String()), 0644); err != nil {
			t.Fatal(err)
		}
	}
}
