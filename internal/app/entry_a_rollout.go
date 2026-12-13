package app

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strconv"

	"yanshi/internal/runtime"
)

// EntryARollout 是按业务线登记的标准循环灰度比例（0–100）。未登记的业务线沿用标准循环。
type EntryARollout map[string]uint8

func ParseEntryARollout(config map[string]string) (EntryARollout, error) {
	rollout := make(EntryARollout, len(config))
	for line, value := range config {
		percent, err := strconv.ParseUint(value, 10, 8)
		if line == "" || err != nil || percent > 100 {
			return nil, fmt.Errorf("entry-a rollout %q: want a percentage from 0 to 100", line)
		}
		rollout[line] = uint8(percent)
	}
	return rollout, nil
}

// SelectImplementation 固定取桶方式，使同一 EndUser 在该业务线的灰度比例递增时留在候选组。
func (r EntryARollout) SelectImplementation(line, endUser string) string {
	percent, enrolled := r[line]
	if !enrolled {
		return runtime.EntryAStandard
	}
	sum := sha256.Sum256(fmt.Appendf(nil, "yanshi/entry-a/v1:%q:%q", line, endUser))
	if binary.BigEndian.Uint64(sum[:8])%100 < uint64(percent) {
		return runtime.EntryAStandard
	}
	return runtime.EntryALegacy
}

// 只在创建 Session 时取桶，已选旧实现的用户不参与下一轮灰度。
func (o Options) creationVersion(line, user string) string {
	version := o.EntryARollout.SelectImplementation(line, user)
	if version == runtime.EntryAStandard && o.UnifiedRead[line] > 0 && o.UnifiedRead.SelectImplementation(line, user) == runtime.EntryAStandard {
		return runtime.EntryAUnifiedRead
	}
	if version == runtime.EntryAStandard && o.UnifiedText[line] > 0 && o.UnifiedText.SelectImplementation(line, user) == runtime.EntryAStandard {
		return runtime.EntryAUnifiedText
	}
	return version
}
