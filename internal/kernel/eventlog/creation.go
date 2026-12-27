package eventlog

import (
	"context"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// CreationReader 批量读取同一分片的首条事实，按请求顺序一一对应。空日志对应 nil。
type CreationReader interface {
	ReadCreations(ctx context.Context, ids []string) ([]*v2.Event, error)
}

// Creations 区分仅预写索引的会话与已提交的会话。缺项、错位和损坏的创建事实都不能静默跳过。
func Creations(ctx context.Context, log Log, ids []string) ([]*v2.Event, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var rows []*v2.Event
	if batch, ok := log.(CreationReader); ok {
		var err error
		rows, err = batch.ReadCreations(ctx, ids)
		if err != nil {
			return nil, err
		}
	} else {
		rows = make([]*v2.Event, len(ids))
		for i, sid := range ids {
			first, err := ReadPage(ctx, log, sid, 0, 1)
			if err != nil {
				return nil, err
			}
			if len(first) != 0 {
				rows[i] = first[0]
			}
		}
	}
	if len(rows) != len(ids) {
		return nil, ErrInvalidPage
	}
	for i, row := range rows {
		if row != nil && (row.GetSessionId() != ids[i] || row.GetSeq() != 1 || row.GetSessionCreated() == nil) {
			return nil, ErrInvalidPage
		}
	}
	return rows, nil
}
