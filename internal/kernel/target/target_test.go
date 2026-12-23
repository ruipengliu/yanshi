package target_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/target"
)

func TestRegistryResolveAndBounds(t *testing.T) {
	limit := int64(25)
	reg, err := target.NewRegistry(
		&target.Target{
			BusinessLine:    "claims",
			ID:              "workflow",
			Version:         "v1",
			Decider:         target.DeciderEndpoint{URL: "https://claims.internal/v2"},
			AllowedModels:   []string{"volc/doubao"},
			Capabilities:    []string{"lookup_policy", "pay_claim"},
			CallBudgetLimit: &limit,
		},
		&target.Target{
			BusinessLine:          "claims",
			ID:                    "workflow",
			Version:               "v2",
			Default:               true,
			Decider:               target.DeciderEndpoint{URL: "https://claims.internal/v2"},
			Call:                  &target.CallEndpoint{PrepareURL: "https://claims.internal/v2/call/prepare"},
			AllowedRealtimeModels: []string{"volc/realtime-v1"},
			Capabilities:          []string{"lookup_policy"},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if !reg.Allows("claims", "workflow") || reg.Allows("other", "workflow") {
		t.Fatal("unexpected Allows result")
	}
	defVer, err := reg.DefaultVersion("claims", "workflow")
	if err != nil || defVer != "v2" {
		t.Fatalf("DefaultVersion = %q, %v; want v2", defVer, err)
	}
	got, err := reg.Resolve("claims", "workflow", "")
	if err != nil || got.Version != "v2" || got.MaxRevisions != target.DefaultMaxRevisions {
		t.Fatalf("Resolve default = %+v, %v", got, err)
	}
	v1, err := reg.Resolve("claims", "workflow", "v1")
	if err != nil || v1.CallBudgetLimit == nil || *v1.CallBudgetLimit != 25 {
		t.Fatalf("Resolve v1 = %+v, %v", v1, err)
	}
	// 修改返回副本不得污染注册表内部状态。
	v1.Capabilities[0] = "tampered"
	v1Again, _ := reg.Resolve("claims", "workflow", "v1")
	if v1Again.Capabilities[0] != "lookup_policy" {
		t.Fatal("Resolve leaked mutable slice")
	}
}

func TestListAllIncludesRetiredWithoutEnablingSelection(t *testing.T) {
	reg, err := target.NewRegistry(
		&target.Target{BusinessLine: "bl2", ID: "voice", Version: "v1", Retired: true, Default: true},
		&target.Target{BusinessLine: "bl1", ID: "voice", Version: "v2"},
		&target.Target{BusinessLine: "bl1", ID: "voice", Version: "v1", Retired: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	all := reg.ListAll("")
	if len(all) != 3 || all[0].BusinessLine != "bl1" || all[0].Version != "v1" ||
		all[1].Version != "v2" || all[2].BusinessLine != "bl2" {
		t.Fatalf("unexpected order: %+v", all)
	}
	all[2].Retired = false
	if got := reg.ListAll("bl2"); len(got) != 1 || !got[0].Retired {
		t.Fatalf("ListAll(bl2) = %+v", got)
	}
	if active := reg.List(""); len(active) != 1 || active[0].Version != "v2" {
		t.Fatalf("List = %+v", active)
	}
	if _, err := reg.DefaultVersion("bl2", "voice"); !errors.Is(err, target.ErrNotFound) || reg.Allows("bl2", "voice") {
		t.Fatalf("retired-only target selectable: %v", err)
	}
}

func TestRegistryRejectsInvalidTargets(t *testing.T) {
	badLimit := int64(-1)
	for name, tc := range map[string]*target.Target{
		"bad-url": {
			BusinessLine: "bl", ID: "t", Version: "1",
			Decider: target.DeciderEndpoint{URL: "http://user:pass@example.com"},
		},
		"call-without-models": {
			BusinessLine: "bl", ID: "t", Version: "1",
			Call: &target.CallEndpoint{PrepareURL: "https://example.com/prepare"},
		},
		"negative-budget": {
			BusinessLine: "bl", ID: "t", Version: "1",
			CallBudgetLimit: &badLimit,
		},
		"empty-capability": {
			BusinessLine: "bl", ID: "t", Version: "1",
			Capabilities: []string{""},
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := target.NewRegistry(tc); !errors.Is(err, target.ErrInvalid) {
				t.Fatalf("expected ErrInvalid, got %v", err)
			}
		})
	}
}

func TestLoadDir(t *testing.T) {
	dir := t.TempDir()
	yamlContent := `
targets:
  - business_line: finance
    id: triage
    version: "2026.1"
    default: true
    decider:
      url: https://triage.internal/v2
      streaming: true
    allowed_models:
      - ark/model-a
    capabilities:
      - ledger_query
`
	if err := os.WriteFile(filepath.Join(dir, "finance.yaml"), []byte(yamlContent), 0o600); err != nil {
		t.Fatal(err)
	}
	reg, err := target.LoadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reg.Resolve("finance", "triage", "")
	if err != nil || got.Version != "2026.1" || !got.Decider.Streaming {
		t.Fatalf("loaded target = %+v, %v", got, err)
	}
}
