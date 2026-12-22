package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/replay"
	"yanshi/internal/runtime"
	"yanshi/internal/session"
)

const observationSchema = 1

var digestKinds = [...]replay.Difference{
	replay.InputReceipts, replay.Waiting, replay.Invalidated, replay.EffectAxes,
	replay.PublicFeed, replay.ModelRequest, replay.OutboxIDs,
}

type observationBuild struct {
	ID             string `json:"id"`
	KeyID          string `json:"key_id"`
	Projection     int    `json:"projection_version"`
	Implementation string `json:"implementation"`
}

type observationFile struct {
	Schema  int                       `json:"schema_version"`
	Build   observationBuild          `json:"build"`
	Samples map[string]observedSample `json:"samples"`
}

type observedSample struct {
	ThroughSeq   uint64                       `json:"through_seq"`
	Source       string                       `json:"source"`
	Binding      string                       `json:"binding"`
	Skip         replay.SkipReason            `json:"skip,omitempty"`
	Incompatible bool                         `json:"incompatible,omitempty"`
	Digests      map[replay.Difference]string `json:"digests,omitempty"`
	Dispatch     map[string]string            `json:"dispatch,omitempty"`
	Incomparable []replay.Difference          `json:"incomparable,omitempty"`
}

func (p shadowProgram) observe(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("replay-observe", flag.ContinueOnError)
	input := fs.String("input", "", "已授权并固定 through_seq 的夹具 JSONL")
	dirs := fs.String("agents", "agents", "本构建的固定 AgentDef 目录，可逗号分隔")
	keyFile := fs.String("key-file", "", "两侧共用的观察摘要密钥文件（至少 32 字节）")
	implementation := fs.String("implementation", "bound", "入口 A 构造实现：bound、entry-a/legacy-v1 或 entry-a/standard-v1")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *input == "" || *keyFile == "" || fs.NArg() != 0 ||
		(*implementation != "bound" && *implementation != runtime.EntryALegacy && *implementation != runtime.EntryAStandard) {
		return errors.New("replay-observe requires -input, -key-file and a supported implementation")
	}
	key, err := os.ReadFile(*keyFile)
	if err != nil {
		return err
	}
	if len(key) < 32 {
		return errors.New("replay-observe: digest key must contain at least 32 bytes")
	}
	build, err := observerBuildID()
	if err != nil {
		return err
	}
	f, err := os.Open(*input)
	if err != nil {
		return err
	}
	defer f.Close()
	agents, _, err := agentdef.LoadDirs(strings.Split(*dirs, ","))
	if err != nil {
		return err
	}
	result := observationFile{Schema: observationSchema, Build: observationBuild{
		ID: build, KeyID: fingerprint(key, "key", nil), Projection: session.ProjectionVersion, Implementation: *implementation,
	}, Samples: map[string]observedSample{}}
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	for i := 1; ; i++ {
		var c shadowCase
		if err := dec.Decode(&c); errors.Is(err, io.EOF) {
			if i == 1 {
				return errors.New("replay-observe: empty input")
			}
			break
		} else if err != nil {
			return fmt.Errorf("replay-observe: invalid input at record %d", i)
		}
		id := fingerprint(key, "sample", fmt.Appendf(nil, "%q:%d", c.SessionID, c.ThroughSeq))
		if _, exists := result.Samples[id]; exists {
			return fmt.Errorf("replay-observe: duplicate sample at record %d", i)
		}
		sample, err := p.observeSample(ctx, c, agents, *implementation, key)
		if err != nil {
			return fmt.Errorf("replay-observe: invalid sample at record %d", i)
		}
		result.Samples[id] = sample
	}
	if p.exits.attempted() {
		return errShadowWrite
	}
	return json.NewEncoder(out).Encode(result)
}

func (p shadowProgram) observeSample(ctx context.Context, c shadowCase, agents *agentdef.Registry, implementation string, key []byte) (observedSample, error) {
	c.Events = c.Events[:min(c.ThroughSeq, uint64(len(c.Events)))]
	if c.Status != "available" {
		// 撤权样本只记录决定与水位。
		c.Events, c.Media, c.Catalog, c.Ledger = nil, nil, nil, nil
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return observedSample{}, err
	}
	result := observedSample{ThroughSeq: c.ThroughSeq, Source: fingerprint(key, "source", raw)}
	skip, err := replay.Observe(ctx, c, c.Cut, func(st *session.State, events []*v1.Event) error {
		result.Binding = st.CreatedEnvelope.GetBizVersion()
		use := implementation
		if use == "bound" {
			use = result.Binding
		}
		var decider runtime.ExecutionPreparer
		switch use {
		case "", runtime.EntryAStandard:
			decider = stdloop.Loop{}
		case runtime.EntryALegacy:
		default:
			return replay.ErrVersionIncompatible
		}
		observation, err := observeProjection(st, events, c.Ledger, p.initialStage)
		if err != nil {
			return err
		}
		observation.ModelRequest, err = observeEntryA(ctx, st, c, agents, decider, p.exits)
		if err != nil {
			return err
		}
		result.Digests = map[replay.Difference]string{}
		for kind, data := range observation.bytes() {
			result.Digests[kind] = fingerprint(key, string(kind), data)
		}
		result.Dispatch = make(map[string]string, len(observation.Dispatch))
		for id, stage := range observation.Dispatch {
			result.Dispatch[fingerprint(key, "effect:"+result.Source, []byte(id))] = stage
		}
		result.Incomparable = observation.Incomparable
		return nil
	})
	if errors.Is(err, replay.ErrVersionIncompatible) {
		result.Incompatible = true
		err = nil
	}
	if skip != "" || result.Incompatible {
		return observedSample{ThroughSeq: result.ThroughSeq, Source: result.Source, Skip: skip, Incompatible: result.Incompatible}, err
	}
	return result, err
}

func observerBuildID() (string, error) {
	path, err := os.Executable()
	if err != nil {
		return "", err
	}
	binary, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer binary.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, binary); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func fingerprint(key []byte, domain string, data []byte) string {
	hash := hmac.New(sha256.New, key)
	_, _ = hash.Write([]byte("yanshi/replay/v1\x00" + domain + "\x00"))
	_, _ = hash.Write(data)
	return hex.EncodeToString(hash.Sum(nil))
}

func digestOK(s string) bool {
	if len(s) != sha256.Size*2 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}
