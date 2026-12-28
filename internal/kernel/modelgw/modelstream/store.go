// Package modelstream 保存受管模型调用的租约、取消和终止证据。
package modelstream

import (
	"context"
	"errors"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/usage"
)

var (
	ErrMissing = errors.New("model stream not found")
	ErrExists  = errors.New("model stream generation already admitted")
	ErrFenced  = errors.New("model stream lease lost")
	ErrDeleted = errors.New("model stream session deleted")
)

// Key 同时绑定授权主体和流代次。OwnerEpoch 是此记录独立的租约代次。
type Key struct {
	Key, SessionID, ExecID string
	Epoch, Generation      uint64
}

// Kind 区分网关调用的计量类别，供失去原 owner 后使用。
type Kind string

const (
	Model  Kind = "model"
	Call   Kind = "call"
	Speech Kind = "speech"
)

type Status string

const (
	Active  Status = "active"
	Ended   Status = "ended"
	Unknown Status = "termination_unknown"
)

type Evidence string

const (
	ProviderCompleted Evidence = "provider_completed"
	NotStarted        Evidence = "not_started"
	// OwnerClosed 证明 owner 正常关闭了本地会话。
	OwnerClosed Evidence = "owner_closed"
)

type CancelRequest struct {
	ID, Reason string
	At         time.Time
}

type Record struct {
	Key
	Kind       Kind
	Owner      string
	OwnerEpoch int64
	LeaseUntil time.Time
	Cancel     CancelRequest
	Status     Status
	Evidence   Evidence
	// Usage 只保存已收到的提供商用量，结清后撤回副本。ID 不携带 Session 信息。
	Usage *usage.Entry
}

// Change 在单条记录的互斥区内执行。零 Status 表示记录缺失，changed 为 false 表示只读。
type Change func(Record, time.Time) (next Record, changed bool, err error)

type Store interface {
	Update(context.Context, Key, Change) (Record, error)
	Get(context.Context, Key) (Record, error)
	// Due 为到期活跃租约和待计量终态分别选取至多 limit 条，逐条复查后才结清。
	// 上限对所有分片合计生效，非正上限不选取候选。
	Due(context.Context, int) ([]Record, error)
	DeleteSession(context.Context, string) error
	HasSession(context.Context, string) (bool, error)
	// Subscribe 只提示重查。空通道禁用通知，续租仍会重查。
	Subscribe(context.Context, string) (<-chan struct{}, func())
}

// Pruner 是可选接口：分批清理已终结且用量已结清的历史模型流控制记录。
type Pruner interface {
	PruneSettled(ctx context.Context, ephemeralBefore, generationBefore time.Time, limit int) (int, error)
}

func Admit(ctx context.Context, s Store, key Key, kind Kind, owner string, ttl time.Duration) (Record, error) {
	return s.Update(ctx, key, func(r Record, now time.Time) (Record, bool, error) {
		if r.Status != "" {
			return r, false, ErrExists
		}
		return Record{Key: key, Kind: kind, Owner: owner, OwnerEpoch: 1, LeaseUntil: now.Add(ttl), Status: Active}, true, nil
	})
}

func owns(r, lease Record, now time.Time) bool {
	return r.Status == Active && r.Owner == lease.Owner && r.OwnerEpoch == lease.OwnerEpoch && now.Before(r.LeaseUntil)
}

func Renew(ctx context.Context, s Store, lease Record, ttl time.Duration) (Record, error) {
	return s.Update(ctx, lease.Key, func(r Record, now time.Time) (Record, bool, error) {
		if !owns(r, lease, now) {
			return r, false, ErrFenced
		}
		if r.Cancel.ID != "" {
			return r, false, nil
		}
		r.LeaseUntil = now.Add(ttl)
		return r, true, nil
	})
}

func Cancel(ctx context.Context, s Store, key Key, id, reason string) (Record, error) {
	return s.Update(ctx, key, func(r Record, now time.Time) (Record, bool, error) {
		if r.Cancel.ID != "" {
			return r, false, nil
		}
		if r.Status != Active {
			return r, false, ErrMissing
		}
		r.Cancel = CancelRequest{ID: id, Reason: reason, At: now}
		return r, true, nil
	})
}

func Finish(ctx context.Context, s Store, lease Record, evidence Evidence, entry *usage.Entry) (Record, error) {
	return s.Update(ctx, lease.Key, func(r Record, now time.Time) (Record, bool, error) {
		if !owns(r, lease, now) {
			return r, false, ErrFenced
		}
		r.Status, r.Evidence, r.Usage = Unknown, evidence, entry
		if evidence != "" {
			r.Status = Ended
		}
		return r, true, nil
	})
}

// Expire 在同一 CAS 内封代并结清。过期时没有终止证据，也没有可安全重放的厂商流。
func Expire(ctx context.Context, s Store, candidate Record, owner, cancelID string) (bool, error) {
	var expired bool
	_, err := s.Update(ctx, candidate.Key, func(r Record, now time.Time) (Record, bool, error) {
		if r.Status != Active || r.OwnerEpoch != candidate.OwnerEpoch || now.Before(r.LeaseUntil) {
			return r, false, nil
		}
		r.Owner, r.OwnerEpoch, r.Status = owner, r.OwnerEpoch+1, Unknown
		if r.Cancel.ID == "" {
			r.Cancel = CancelRequest{ID: cancelID, Reason: "owner_expired", At: now}
		}
		expired = true
		return r, true, nil
	})
	return expired, err
}

func MarkSettled(ctx context.Context, s Store, receipt Record) (bool, error) {
	var settled bool
	_, err := s.Update(ctx, receipt.Key, func(r Record, _ time.Time) (Record, bool, error) {
		if r.Usage == nil || r.OwnerEpoch != receipt.OwnerEpoch || r.Usage.ID != receipt.Usage.ID {
			return r, false, nil
		}
		r.Usage = nil
		settled = true
		return r, true, nil
	})
	return settled, err
}
