package sim

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/interaction"
)

// fingerprintInteractions 检查相同日志在三种存储装配中的水位、交互及响应位置。
func (w *World) fingerprintInteractions(dst io.Writer, sid string, events []*v1.Event) {
	ctx := context.Background()
	if len(events) == 0 {
		return
	}
	through := events[len(events)-1].GetSeq()
	seq, err := w.stores.Interactions.Watermark(ctx, sid)
	fmt.Fprintf(dst, "interactions@%d:%v;", seq, err)
	seen := map[string]bool{}
	write := func(id string) {
		if seen[id] {
			return
		}
		seen[id] = true
		r, err := w.stores.Interactions.Lookup(ctx, sid, id, through)
		fmt.Fprintf(dst, "%s:%v;", id, err)
		_ = json.NewEncoder(dst).Encode(r)
	}
	for _, e := range events {
		switch {
		case e.GetInteractionOpened() != nil:
			write(e.GetInteractionOpened().GetInteractionId())
		case e.GetToolCallStarted().GetNodeId() == "@user":
			write(interaction.QuestionID(e.GetToolCallStarted().GetCallId()))
		case e.GetToolResult().GetAttempt() > 0:
			for _, b := range e.GetToolResult().GetContent() {
				if card := b.GetCard(); card != nil {
					for _, b := range card.GetButtons() {
						write(interaction.CardActionID(card.GetCallId(), b.GetId()))
					}
					for _, b := range card.GetBody() {
						for _, item := range b.GetList().GetItems() {
							if item.GetAction() != "" {
								write(interaction.CardActionID(card.GetCallId(), item.GetAction()))
							}
						}
					}
				}
			}
		}
	}
}
