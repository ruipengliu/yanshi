package core

import (
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestValidateAndParseScheduleDueAt(t *testing.T) {
	now := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)

	got, err := ValidateScheduleDueAt(now.Add(time.Hour), now)
	if err != nil || !got.Equal(now.Add(time.Hour)) {
		t.Fatalf("ValidateScheduleDueAt = (%v, %v)", got, err)
	}
	if _, err := ValidateScheduleDueAt(time.Time{}, now); !errors.Is(err, ErrScheduleInvalid) {
		t.Fatalf("expected ErrScheduleInvalid for zero time, got %v", err)
	}
	if _, err := ValidateScheduleDueAt(now, now); !errors.Is(err, ErrScheduleInvalid) {
		t.Fatalf("expected ErrScheduleInvalid for past/equal time, got %v", err)
	}
	if _, err := ValidateScheduleDueAt(now.Add(MaxScheduleHorizon+time.Second), now); !errors.Is(err, ErrScheduleInvalid) {
		t.Fatalf("expected ErrScheduleInvalid beyond horizon, got %v", err)
	}

	parsed, err := ParseScheduleDueAt("2026-06-01T12:30:00+02:00", now)
	if err != nil || !parsed.Equal(time.Date(2026, 6, 1, 10, 30, 0, 0, time.UTC)) {
		t.Fatalf("ParseScheduleDueAt = (%v, %v)", parsed, err)
	}
	if _, err := ParseScheduleDueAt("not-a-time", now); !errors.Is(err, ErrScheduleInvalid) {
		t.Fatalf("expected ErrScheduleInvalid for malformed timestamp, got %v", err)
	}
}

func TestIsScheduleInput(t *testing.T) {
	if !IsScheduleInput("schedule_") || IsScheduleInput("schedule") || IsScheduleInput("x_schedule_123") {
		t.Error("reserved schedule input prefix changed")
	}
}

func TestDeletedPayloadFailsClosedOnApply(t *testing.T) {
	now := timestamppb.New(time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC))
	st, err := Reduce([]*v1.Event{{
		Id: "e1", SessionId: "ses_1", Seq: 1, Time: now,
		Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "bl", EndUser: "u", Target: &v1.TargetRef{TargetId: "t1"},
		}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, fieldNum := range []protowire.Number{22, 23, 24, 25, 26, 27, 28, 29} {
		raw, err := proto.Marshal(&v1.Event{Id: "e2", SessionId: "ses_1", Seq: 2, Time: now})
		if err != nil {
			t.Fatal(err)
		}
		// 模拟旧日志中已删除的 oneof 字段编号，解码后 payload 为空并进入 unknown fields。
		raw = protowire.AppendTag(raw, fieldNum, protowire.BytesType)
		raw = protowire.AppendBytes(raw, []byte{0x0a, 0x03, 'o', 'n', 'e'})
		decoded := &v1.Event{}
		if err := proto.Unmarshal(raw, decoded); err != nil {
			t.Fatalf("unmarshal legacy event field %d: %v", fieldNum, err)
		}
		if err := st.Apply(decoded); err == nil || !strings.Contains(err.Error(), "unknown event payload") {
			t.Fatalf("field %d: expected fail-closed unknown payload error, got %v", fieldNum, err)
		}
	}
}
