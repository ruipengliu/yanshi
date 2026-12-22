package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/replay"
)

type shadowCase struct {
	replay.Cut
	Status       string            `json:"status"`
	Events       []json.RawMessage `json:"events"`
	Catalog      *catalogFacts     `json:"catalog"`
	Ledger       *ledgerFacts      `json:"ledger,omitempty"`
	Media        map[string][]byte `json:"media"`
	ForceCompact bool              `json:"force_compact"`
}

func (c shadowCase) Access(_ context.Context, cut replay.Cut) (replay.SkipReason, error) {
	if cut != c.Cut || c.Status == "" {
		return "", errors.New("missing authorization for replay cut")
	}
	if c.Status == "available" {
		return "", nil
	}
	return replay.SkipReason(c.Status), nil
}

func (c shadowCase) Read(_ context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	if sid != c.SessionID || c.Status != "available" || after > uint64(len(c.Events)) {
		return nil, errors.New("replay prefix unavailable")
	}
	raw := c.Events[after:min(uint64(len(c.Events)), after+uint64(limit))]
	events := make([]*v1.Event, len(raw))
	for i, data := range raw {
		e := new(v1.Event)
		if err := protojson.Unmarshal(data, e); err != nil {
			return nil, fmt.Errorf("event at seq %d: %w", after+uint64(i)+1, replay.ErrVersionIncompatible)
		}
		events[i] = e
	}
	return events, nil
}

type shadowReport struct {
	Baseline     observationBuild          `json:"baseline"`
	Candidate    observationBuild          `json:"candidate"`
	Matched      int                       `json:"matched"`
	Different    int                       `json:"different"`
	Incomplete   int                       `json:"incomplete"`
	Differences  map[replay.Difference]int `json:"differences"`
	Incomparable map[replay.Difference]int `json:"incomparable"`
	Skipped      map[replay.SkipReason]int `json:"skipped"`
}

func replayShadowCmd(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("replay-shadow", flag.ContinueOnError)
	baseline := fs.String("baseline", "", "基线构建的观察文件")
	candidate := fs.String("candidate", "", "候选构建的观察文件")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *baseline == "" || *candidate == "" || fs.NArg() != 0 {
		return errors.New("replay-shadow requires -baseline and -candidate")
	}
	old, err := readObservations(*baseline)
	if err != nil {
		return err
	}
	next, err := readObservations(*candidate)
	if err != nil {
		return err
	}
	if old.Build.KeyID != next.Build.KeyID || len(old.Samples) != len(next.Samples) {
		return errors.New("replay-shadow: observation keys or sample counts differ")
	}
	report, err := compareObservations(old, next)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(out).Encode(report); err != nil {
		return err
	}
	if report.Different > 0 || report.Incomplete > 0 {
		return errors.New("replay-shadow: differences or incomparable observations found")
	}
	return nil
}

func readObservations(path string) (observationFile, error) {
	var result observationFile
	f, err := os.Open(path)
	if err != nil {
		return result, err
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&result); err != nil {
		return result, errors.New("replay-shadow: invalid observation file")
	}
	if err := dec.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		return result, errors.New("replay-shadow: trailing observation data")
	}
	if result.Schema != observationSchema || !digestOK(result.Build.ID) || result.Build.Projection == 0 ||
		!digestOK(result.Build.KeyID) || len(result.Samples) == 0 {
		return result, errors.New("replay-shadow: unsupported or incomplete observation file")
	}
	for id, s := range result.Samples {
		if !digestOK(id) || s.ThroughSeq == 0 || !digestOK(s.Source) || !s.Skip.Valid() ||
			(s.Skip != "" && s.Incompatible) {
			return result, errors.New("replay-shadow: invalid sample metadata")
		}
		if s.Skip != "" || s.Incompatible {
			continue
		}
		for _, kind := range digestKinds {
			if !digestOK(s.Digests[kind]) {
				return result, errors.New("replay-shadow: incomplete observation digests")
			}
		}
		for key, stage := range s.Dispatch {
			if !digestOK(key) || (stage != "" && !validStage(stage)) {
				return result, errors.New("replay-shadow: invalid dispatch observation")
			}
		}
		for _, kind := range s.Incomparable {
			if kind != replay.Waiting && kind != replay.Invalidated {
				return result, errors.New("replay-shadow: invalid incomparable observation")
			}
		}
	}
	return result, nil
}

func compareObservations(old, next observationFile) (shadowReport, error) {
	report := shadowReport{
		Baseline: old.Build, Candidate: next.Build, Differences: map[replay.Difference]int{},
		Incomparable: map[replay.Difference]int{}, Skipped: map[replay.SkipReason]int{},
	}
	for id, a := range old.Samples {
		b, ok := next.Samples[id]
		if !ok || a.ThroughSeq != b.ThroughSeq {
			return report, errors.New("replay-shadow: sample sets differ")
		}
		if a.Source != b.Source {
			return report, errors.New("replay-shadow: frozen input differs")
		}
		switch {
		case a.Incompatible || b.Incompatible:
			report.Different++
			report.Differences[replay.Version]++
		case a.Skip != "" && a.Skip == b.Skip:
			report.Skipped[a.Skip]++
		case a.Skip != b.Skip:
			report.Different++
			report.Differences[replay.SourceStatus]++
		default:
			if a.Binding != b.Binding {
				report.Different++
				report.Differences[replay.Version]++
				continue
			}
			report.compareSample(a, b)
		}
	}
	return report, nil
}

func (r *shadowReport) compareSample(a, b observedSample) {
	incomplete := make(map[replay.Difference]bool)
	for _, kind := range a.Incomparable {
		incomplete[kind] = true
	}
	for _, kind := range b.Incomparable {
		incomplete[kind] = true
	}
	// 派发前阶段缺失只影响派发轴。结果知识和取消处置仍可独立核对。
	stageDiff := false
	for id, left := range a.Dispatch {
		right, ok := b.Dispatch[id]
		if !ok || left == "" || right == "" {
			incomplete[replay.EffectAxes] = true
		} else if left != right {
			stageDiff = true
		}
	}
	for id, stage := range b.Dispatch {
		if _, ok := a.Dispatch[id]; !ok || stage == "" {
			incomplete[replay.EffectAxes] = true
		}
	}
	different := false
	for _, kind := range digestKinds {
		if kind != replay.EffectAxes && incomplete[kind] {
			continue
		}
		if a.Digests[kind] != b.Digests[kind] || (kind == replay.EffectAxes && stageDiff) {
			r.Differences[kind]++
			different = true
		}
	}
	for kind := range incomplete {
		r.Incomparable[kind]++
	}
	if different {
		r.Different++
	}
	if len(incomplete) > 0 {
		r.Incomplete++
	}
	if !different && len(incomplete) == 0 {
		r.Matched++
	}
}
