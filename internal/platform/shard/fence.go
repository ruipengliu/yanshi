package shard

import (
	"errors"
	"fmt"
)

// SlotState 描述单个槽位在在线迁槽期间的生命周期状态。
type SlotState string

const (
	SlotActive    SlotState = ""
	SlotMigrating SlotState = "migrating"
	SlotFenced    SlotState = "fenced"
)

// ErrSlotFenced 表示目标槽位正处于迁槽围栏中，调用方可按 503 重试。
var ErrSlotFenced = fmt.Errorf("%w: slot fenced for migration", ErrUnavailable)

// FenceRange 声明一个连续槽位闭区间的迁槽围栏状态。
type FenceRange struct {
	First int       `json:"first"`
	Last  int       `json:"last"`
	State SlotState `json:"state"`
}

func applyFences(table *Table, fences []FenceRange) error {
	var seen [SlotCount]bool
	for _, f := range fences {
		if f.First < 0 || f.Last >= SlotCount || f.First > f.Last {
			return fmt.Errorf("shard: invalid fence range %+v", f)
		}
		if f.State != SlotActive && f.State != SlotMigrating && f.State != SlotFenced {
			return fmt.Errorf("shard: invalid fence state %q", f.State)
		}
		for slot := f.First; slot <= f.Last; slot++ {
			if seen[slot] {
				return fmt.Errorf("shard: duplicate fence for slot %d", slot)
			}
			seen[slot] = true
			table.fences[slot] = f.State
		}
	}
	return nil
}

// State 返回槽位当前的围栏状态。
func (t Table) State(slot int) (SlotState, error) {
	if !t.valid || slot < 0 || slot >= SlotCount {
		return SlotActive, fmt.Errorf("shard: invalid table or slot %d", slot)
	}
	return t.fences[slot], nil
}

// IsFenced 报告错误是否源自迁槽围栏。
func IsFenced(err error) bool { return errors.Is(err, ErrSlotFenced) }
