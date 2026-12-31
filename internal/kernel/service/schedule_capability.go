package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/schedule"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// ScheduleCapability 经与 HTTP 相同的入口管理单次延时唤醒（WakeAt）。
func (s *Service) ScheduleCapability() capability.Capability { return scheduleCapability{s} }

type scheduleCapability struct{ service *Service }

type scheduleArguments struct {
	Action     string `json:"action"`
	Input      string `json:"input"`
	DueAt      string `json:"due_at"`
	ScheduleID string `json:"schedule_id"`
}

func textBlocks(s string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: s}}}}
}

func blocksText(blocks []*v1.ContentBlock) string {
	var b strings.Builder
	for _, blk := range blocks {
		if t := blk.GetText(); t != nil {
			b.WriteString(t.GetText())
		}
	}
	return b.String()
}

func truncateText(s string, maxRunes int) (string, bool) {
	r := []rune(s)
	if len(r) <= maxRunes {
		return s, false
	}
	return string(r[:maxRunes]), true
}

func (c scheduleCapability) Spec() capability.Spec {
	return capability.Spec{
		Name:        "schedule",
		Description: "Manage one-shot delayed wake-ups (WakeAt). Actions: create, list, cancel.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"action":{"type":"string","enum":["create","list","cancel"]},"input":{"type":"string"},"due_at":{"type":"string","format":"date-time"},"schedule_id":{"type":"string"}},"required":["action"],"additionalProperties":false}`),
		Idempotent:  true,
		Risk:        v1.Risk_RISK_LOW,
	}
}

func scheduleCallID(callID string) string {
	sum := sha256.Sum256([]byte(callID))
	return fmt.Sprintf("sch_%x", sum[:8])
}

func (c scheduleCapability) parse(inv capability.Invocation) (scheduleArguments, CreateScheduleRequest, error) {
	var in scheduleArguments
	invalid := func(reason string) (scheduleArguments, CreateScheduleRequest, error) {
		return in, CreateScheduleRequest{}, fmt.Errorf("%w: %s", schedule.ErrInvalid, reason)
	}
	if json.Unmarshal([]byte(inv.Arguments), &in) != nil {
		return invalid("arguments must be a JSON object with action: create, list, or cancel")
	}
	req := CreateScheduleRequest{ScheduleID: scheduleCallID(inv.CallID), Input: textBlocks(in.Input), By: "agent"}
	switch in.Action {
	case "list":
		return in, req, nil
	case "cancel":
		if strings.TrimSpace(in.ScheduleID) == "" || len(in.ScheduleID) > 128 || strings.ContainsAny(in.ScheduleID, "\r\n\x00") {
			return invalid("schedule_id is required for cancel")
		}
		return in, req, nil
	case "create":
		if inv.State != nil && inv.State.Created.GetParent() != nil {
			return invalid("delegated sessions cannot create schedules")
		}
		if strings.TrimSpace(in.Input) == "" {
			return invalid("input is required for create")
		}
		due, err := schedule.ParseDueAt(in.DueAt, c.service.Store.Clock.Now())
		if err != nil {
			return in, CreateScheduleRequest{}, err
		}
		req.DueAt = due
		return in, req, nil
	default:
		return invalid("action must be create, list, or cancel")
	}
}

func (c scheduleCapability) Check(_ context.Context, inv capability.Invocation) error {
	in, _, err := c.parse(inv)
	if err != nil || in.Action != "create" {
		return err
	}
	if inv.State != nil && len(inv.State.OpenSchedules()) >= session.MaxSchedules {
		return fmt.Errorf("%w: at most %d active schedules", schedule.ErrInvalid, session.MaxSchedules)
	}
	return nil
}

func (c scheduleCapability) ApprovalSummary(inv capability.Invocation) string {
	in, req, err := c.parse(inv)
	if err != nil {
		return ""
	}
	switch in.Action {
	case "create":
		text, _ := truncateText(in.Input, 200)
		return fmt.Sprintf("create schedule at %s: %s", req.DueAt.UTC().Format(time.RFC3339), text)
	case "cancel":
		text := ""
		if inv.State != nil {
			if item := inv.State.Schedules[in.ScheduleID]; item != nil {
				text, _ = truncateText(blocksText(item.Created.GetInput()), 200)
			}
		}
		return fmt.Sprintf("cancel schedule %s: %s", in.ScheduleID, text)
	}
	return ""
}

func (c scheduleCapability) Invoke(ctx context.Context, inv capability.Invocation) ([]*v1.ContentBlock, error) {
	in, req, err := c.parse(inv)
	if err != nil {
		return nil, err
	}
	var result string
	switch in.Action {
	case "create":
		var item *session.Schedule
		item, err = c.service.CreateSchedule(ctx, inv.SessionID, req)
		if err == nil {
			if item.NextDue.IsZero() {
				result = "schedule " + item.Created.GetScheduleId() + " already completed"
			} else {
				result = "created schedule " + item.Created.GetScheduleId() + " due at " + item.NextDue.UTC().Format(time.RFC3339)
			}
		}
	case "list":
		var items []*session.Schedule
		items, err = c.service.ListSchedules(ctx, inv.SessionID)
		result = "no active schedules"
		if err == nil && len(items) > 0 {
			var b strings.Builder
			for _, item := range items {
				fmt.Fprintf(&b, "- %s: %s (due %s)\n", item.Created.GetScheduleId(), blocksText(item.Created.GetInput()), item.NextDue.UTC().Format(time.RFC3339))
			}
			result = strings.TrimSuffix(b.String(), "\n")
		}
	case "cancel":
		err = c.service.CancelSchedule(ctx, inv.SessionID, in.ScheduleID, "agent")
		if errors.Is(err, ErrNotFound) {
			err = nil
			result = "schedule " + in.ScheduleID + " is not active"
		} else {
			result = "cancelled schedule " + in.ScheduleID
		}
	}
	if err != nil {
		if errors.Is(err, schedule.ErrInvalid) {
			return nil, err
		}
		if errors.Is(err, ErrInvalid) {
			return nil, fmt.Errorf("%w: %s", schedule.ErrInvalid, strings.TrimPrefix(err.Error(), ErrInvalid.Error()+": "))
		}
		return nil, errors.New("schedule operation failed")
	}
	return textBlocks(result), nil
}
