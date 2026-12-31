package service_test

import (
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func testTextBlocks(s string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: s}}}}
}

func testBlockText(blocks []*v1.ContentBlock) string {
	var b strings.Builder
	for _, block := range blocks {
		if t := block.GetText(); t != nil {
			b.WriteString(t.GetText())
		}
	}
	return b.String()
}
