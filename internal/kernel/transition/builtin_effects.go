package transition

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"time"
)

// InteractionEffectParams 是 EFFECT_KIND_INTERACTION 的规范参数视图。
type InteractionEffectParams struct {
	Kind           string
	Version        uint64
	ResponderScope []string
	Deadline       time.Time
	PayloadRef     string
}

// ScheduleEffectParams 是 EFFECT_KIND_SCHEDULE 的规范参数视图。
type ScheduleEffectParams struct {
	Action     string
	ScheduleID string
	Text       string
	RawDueAt   string
	By         string
}

func decodeSingleJSONObject(raw string, dst any) error {
	if len(raw) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader([]byte(raw)))
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return fmt.Errorf("unexpected trailing JSON token")
	}
	return nil
}

// DecodeInteractionEffectParams 规范解码内置交互效果参数并填充默认值。
func DecodeInteractionEffectParams(rawJSON, fallbackRecipient string) (InteractionEffectParams, error) {
	var wire struct {
		Kind           string   `json:"kind"`
		Version        uint64   `json:"version"`
		ResponderScope []string `json:"responder_scope"`
		Deadline       string   `json:"deadline"`
		PayloadRef     string   `json:"payload_ref"`
	}
	if err := decodeSingleJSONObject(rawJSON, &wire); err != nil {
		return InteractionEffectParams{}, fmt.Errorf("%w: invalid interaction params", ErrInvalid)
	}
	out := InteractionEffectParams{
		Kind:           wire.Kind,
		Version:        wire.Version,
		ResponderScope: wire.ResponderScope,
		PayloadRef:     wire.PayloadRef,
	}
	if out.Kind == "" {
		out.Kind = "interaction"
	}
	if out.Version == 0 {
		out.Version = 1
	}
	if len(out.ResponderScope) == 0 && fallbackRecipient != "" {
		out.ResponderScope = []string{fallbackRecipient}
	}
	if wire.Deadline != "" {
		d, err := time.Parse(time.RFC3339Nano, wire.Deadline)
		if err != nil {
			return InteractionEffectParams{}, fmt.Errorf("%w: invalid interaction deadline", ErrInvalid)
		}
		out.Deadline = d
	}
	return out, nil
}

// DecodeScheduleEffectParams 规范解码内置单次延时唤醒效果参数。
// 同时传入不同值的 due_at 与 at 时按 Fail-Closed 拒绝歧义参数。
func DecodeScheduleEffectParams(rawJSON, fallbackResource string) (ScheduleEffectParams, error) {
	var wire struct {
		Action     string `json:"action"`
		ScheduleID string `json:"schedule_id"`
		Text       string `json:"text"`
		At         string `json:"at"`
		DueAt      string `json:"due_at"`
		By         string `json:"by"`
	}
	if err := decodeSingleJSONObject(rawJSON, &wire); err != nil {
		return ScheduleEffectParams{}, fmt.Errorf("%w: invalid schedule params", ErrInvalid)
	}
	if wire.DueAt != "" && wire.At != "" && wire.DueAt != wire.At {
		return ScheduleEffectParams{}, fmt.Errorf("%w: conflicting schedule due_at and at", ErrInvalid)
	}
	rawDue := wire.DueAt
	if rawDue == "" {
		rawDue = wire.At
	}
	out := ScheduleEffectParams{
		Action:     wire.Action,
		ScheduleID: wire.ScheduleID,
		Text:       wire.Text,
		RawDueAt:   rawDue,
		By:         wire.By,
	}
	if out.Action == "" {
		out.Action = "create"
	}
	if out.ScheduleID == "" {
		out.ScheduleID = fallbackResource
	}
	if out.By == "" {
		out.By = "service"
	}
	return out, nil
}

// DecodeCancelEffectTarget 解析内置取消效果的目标 effect_id。
// 当账本列与 params_json 同时指定了不同的 target_effect_id 时 Fail-Closed 拒绝。
func DecodeCancelEffectTarget(rawJSON, rowTargetID, fallbackResource string) (string, error) {
	var wire struct {
		TargetEffectID string `json:"target_effect_id"`
	}
	if err := decodeSingleJSONObject(rawJSON, &wire); err != nil {
		return "", fmt.Errorf("%w: invalid cancel params", ErrInvalid)
	}
	if rowTargetID != "" && wire.TargetEffectID != "" && rowTargetID != wire.TargetEffectID {
		return "", fmt.Errorf("%w: conflicting cancel target_effect_id", ErrInvalid)
	}
	if rowTargetID != "" {
		return rowTargetID, nil
	}
	if wire.TargetEffectID != "" {
		return wire.TargetEffectID, nil
	}
	return fallbackResource, nil
}
