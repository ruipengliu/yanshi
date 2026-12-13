// Package callhistory 在迁移期间保留旧导入，所有渲染均由 agent/callhistory 实现。
package callhistory

import (
	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agent/callhistory"
	"yanshi/internal/realtime"
)

const FromCallNote = callhistory.FromCallNote
const FromCallSpeaker = callhistory.FromCallSpeaker

func EvidenceText(f *v1.StreamEvidenceRecorded) string { return callhistory.EvidenceText(f) }
func CallPlaybackLabel(t *v1.CallTranscript) string    { return callhistory.CallPlaybackLabel(t) }
func CallTranscriptText(t *v1.CallTranscript) string   { return callhistory.CallTranscriptText(t) }
func RecentTurns(events []*v1.Event, compaction *v1.ContextCompacted) []realtime.Turn {
	return callhistory.RecentTurns(events, compaction)
}
