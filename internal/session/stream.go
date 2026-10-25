package session

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	v1 "yanshi/gen/yanshi/v1"
)

// StreamTranscript 是旁听转写的流（ADR-0036、ADR-0039）：佩戴者与他人的日常对话，按说话人区分来源。
const StreamTranscript = "transcript"

// streams 是平台登记的流的种类（docs/design/m5-inputs-triggers-loops.md §5）。种类决定片段的校验（CheckCapture）、
// 内容安全的送检方式、来源的推导（Provenance）与给模型看的格式；业务线只能在 AgentDef 中声明接收哪些已登记的流。
// 非文字的种类每一种另立 ADR（ADR-0036 只收文字）。
var streams = map[string]bool{StreamTranscript: true}

// KnownStream 报告 name 是否是平台登记的流。
func KnownStream(name string) bool { return streams[name] }

// TriggerInputID 不接受客户端自报：来源由 RunRequested.trigger 决定，ID 只用于同一位置的去重。
func TriggerInputID(stream string, seq uint64) string {
	return "trigger_" + stream + "_" + strconv.FormatUint(seq, 10)
}

// IsTriggerInputID 让客户端不能预占平台将要使用的位置 ID；来源仍只由 trigger 标记决定。
func IsTriggerInputID(id string) bool { return strings.HasPrefix(id, "trigger_") }

func (s *State) checkTrigger(m *v1.RunRequested) error {
	t := m.GetTrigger()
	if t == nil {
		if IsTriggerInputID(m.GetInputId()) {
			return fmt.Errorf("trigger input id without platform trigger")
		}
		return nil
	}
	pos := s.Captures.Streams[t.GetStream()]
	if !KnownStream(t.GetStream()) || t.GetCaptureSeq() == 0 || t.GetCaptureSeq() != pos.LastSeq || t.GetCaptureSeq() <= pos.TriggeredSeq {
		return fmt.Errorf("invalid trigger position")
	}
	if m.GetFromCall() != "" || len(m.GetInput()) != 1 || m.GetInput()[0].GetText() == nil || m.GetInput()[0].GetText().GetText() == "" || m.GetInputId() != TriggerInputID(t.GetStream(), t.GetCaptureSeq()) {
		return fmt.Errorf("invalid trigger input")
	}
	return nil
}

// checkCaptureRead 校验 captures 结果中的读取位置。位置本身由 captures 解析，这里只校验结构。
func checkCaptureRead(rd *v1.CaptureRead) error {
	switch {
	case !KnownStream(rd.GetStream()):
		return fmt.Errorf("unknown stream %q", rd.GetStream())
	case rd.GetAfter() == "":
		return fmt.Errorf("empty position")
	case rd.GetExchangeGapMs() <= 0:
		return fmt.Errorf("exchange gap %dms", rd.GetExchangeGapMs())
	}
	return nil
}

// sortedReads 按流名排序，快照的序列化因此是确定的。
func sortedReads(m map[string]*v1.CaptureRead) []*v1.CaptureRead {
	out := make([]*v1.CaptureRead, 0, len(m))
	for _, k := range slices.Sorted(maps.Keys(m)) {
		out = append(out, m[k])
	}
	return out
}

func readMap(rs []*v1.CaptureRead) map[string]*v1.CaptureRead {
	if len(rs) == 0 {
		return nil
	}
	m := make(map[string]*v1.CaptureRead, len(rs))
	for _, r := range rs {
		m[r.GetStream()] = r
	}
	return m
}
