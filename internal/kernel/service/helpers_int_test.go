package service

import v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"

func testTextBlocks(s string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: s}}}}
}
