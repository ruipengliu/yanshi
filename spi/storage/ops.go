package storage

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/spi"
)

// ShardStatus reports per-shard readiness metrics exposed on /readyz.
type ShardStatus struct {
	Shard      int  `json:"shard"`
	SQL        bool `json:"sql"`
	Migrations bool `json:"migrations"`
	Version    int  `json:"migration_version"`
	Listen     bool `json:"listen"`
	Identity   bool `json:"identity"`
}

// HealthReport summarizes backend readiness for single-node or sharded deployments.
type HealthReport struct {
	Ready         bool          `json:"ready"`
	Sharded       bool          `json:"-"`
	RoutingDigest string        `json:"-"`
	Shards        []ShardStatus `json:"shards,omitempty"`
	Err           error         `json:"-"`
}

// HealthChecker verifies storage availability for /readyz.
type HealthChecker interface {
	CheckHealth(ctx context.Context, roles map[spi.Role]bool) HealthReport
}

// StaticHealth is a trivial HealthChecker always reporting ready (used by memory backends).
type StaticHealth struct{}

// CheckHealth always returns a healthy unsharded report.
func (StaticHealth) CheckHealth(context.Context, map[spi.Role]bool) HealthReport {
	return HealthReport{Ready: true}
}

// MoveSlotsRequest parameterizes an online slot resharding operation.
type MoveSlotsRequest struct {
	FromShard           int
	ToShard             int
	FromTarget          string
	ToTarget            string
	TargetShard         int
	Slots               []int
	Generation          int64
	DrainTimeout        time.Duration
	AbortOnDrainTimeout bool
	PreCopy             bool
	PurgeSource         bool
	DryRun              bool
}

// MoveSlotsReport describes the outcome of a MoveSlots operation.
type MoveSlotsReport struct {
	MoveID      string         `json:"move_id,omitempty"`
	SourceShard int            `json:"source_shard"`
	TargetShard int            `json:"target_shard"`
	Slots       []int          `json:"slots"`
	Generation  int64          `json:"generation"`
	DryRun      bool           `json:"dry_run"`
	PreCopied   bool           `json:"pre_copied"`
	Purged      bool           `json:"purged"`
	Rows        map[string]int `json:"rows,omitempty"`
	Details     any            `json:"details,omitempty"`
}

// PurgeFencedRequest parameterizes cleanup of fenced source slots after handoff.
type PurgeFencedRequest struct {
	FromShard      int
	ToShard        int
	FromTarget     string
	ToTarget       string
	Slots          []int
	ExpectedMoveID string
	MinGeneration  int64
	LockTimeout    time.Duration
	DryRun         bool
}

// PurgeFencedReport describes the outcome of a PurgeFenced operation.
type PurgeFencedReport struct {
	SourceShard int            `json:"source_shard"`
	Slots       []int          `json:"slots"`
	DryRun      bool           `json:"dry_run"`
	Rows        map[string]int `json:"rows,omitempty"`
	Details     any            `json:"details,omitempty"`
}

// Resharder executes online slot migrations and post-handoff fenced cleanup.
type Resharder interface {
	MoveSlots(ctx context.Context, req MoveSlotsRequest) (*MoveSlotsReport, error)
	PurgeFenced(ctx context.Context, req PurgeFencedRequest) (*PurgeFencedReport, error)
}

// ParseSlotSpec parses a comma-separated list of slot numbers and inclusive
// ranges (e.g. "0-127,256") in [0, 1023] into a sorted, deduplicated slice.
func ParseSlotSpec(raw string) ([]int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, errors.New("storage: empty slot specification")
	}
	seen := make(map[int]bool)
	var out []int
	for part := range strings.SplitSeq(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, errors.New("storage: empty slot range entry")
		}
		if loStr, hiStr, isRange := strings.Cut(part, "-"); isRange {
			lo, err := strconv.Atoi(strings.TrimSpace(loStr))
			if err != nil {
				return nil, fmt.Errorf("storage: invalid slot range start: %w", err)
			}
			hi, err := strconv.Atoi(strings.TrimSpace(hiStr))
			if err != nil {
				return nil, fmt.Errorf("storage: invalid slot range end: %w", err)
			}
			if lo < 0 || hi > 1023 || lo > hi {
				return nil, fmt.Errorf("storage: slot range %d-%d out of bounds [0,1023]", lo, hi)
			}
			for s := lo; s <= hi; s++ {
				if !seen[s] {
					seen[s] = true
					out = append(out, s)
				}
			}
			continue
		}
		s, err := strconv.Atoi(part)
		if err != nil {
			return nil, fmt.Errorf("storage: invalid slot number: %w", err)
		}
		if s < 0 || s > 1023 {
			return nil, fmt.Errorf("storage: slot %d out of bounds [0,1023]", s)
		}
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	slices.Sort(out)
	return out, nil
}
