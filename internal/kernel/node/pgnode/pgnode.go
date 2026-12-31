// Package pgnode 是 node.Directory 与 node.Inbox 的 PostgreSQL 实现。
package pgnode

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

type Directory struct {
	pool     *pgxpool.Pool
	notifier *pg.Notifier
	clock    clock.Clock
}

func NewDirectory(pool *pgxpool.Pool, n *pg.Notifier, c clock.Clock) *Directory {
	return &Directory{pool: pool, notifier: n, clock: c}
}

var _ node.Directory = (*Directory)(nil)

const lockEndUserInbox = `SELECT pg_advisory_xact_lock(hashtextextended('yanshi:node-inbox:' || $1::text, 0))`
const lockEndUserInboxShared = `SELECT pg_advisory_xact_lock_shared(hashtextextended('yanshi:node-inbox:' || $1::text, 0))`

func (d *Directory) Register(ctx context.Context, info node.Info) (string, uint64, error) {
	caps, err := proto.Marshal(&v1.CapabilitySet{Capabilities: info.Capabilities, DispatchSelection: info.DispatchSelection})
	if err != nil {
		return "", 0, err
	}
	base := node.SanitizeLabel(info.Label)
	// 并发注册可能在同一标签上撞唯一约束，重试即可。
	for range 8 {
		var label string
		var gen int64
		err := pgx.BeginFunc(ctx, d.pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, lockEndUserInboxShared, info.Scope.EndUser); err != nil {
				return err
			}
			var bl, user string
			err := tx.QueryRow(ctx, `SELECT business_line, end_user FROM nodes WHERE end_user = $1 AND node_id = $2 FOR UPDATE`, info.Scope.EndUser, info.NodeID).Scan(&bl, &user)
			switch {
			case errors.Is(err, pgx.ErrNoRows):
			case err != nil:
				return err
			case bl != info.Scope.BusinessLine || user != info.Scope.EndUser:
				return fmt.Errorf("node %s belongs to another scope", info.NodeID)
			}
			rows, err := tx.Query(ctx, `SELECT label FROM nodes WHERE business_line = $1 AND end_user = $2 AND node_id <> $3`,
				info.Scope.BusinessLine, info.Scope.EndUser, info.NodeID)
			if err != nil {
				return err
			}
			taken, err := pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil {
				return err
			}
			used := map[string]bool{}
			for _, l := range taken {
				used[l] = true
			}
			label = base
			for n := 2; used[label]; n++ {
				label = fmt.Sprintf("%s-%d", base, n)
			}
			// 归属在 UPSERT 中再判一次：上面的 FOR UPDATE 锁不住尚不存在的行，同一 EndUser 的两个业务线并发首次注册同一 ID 时
			// 都能通过前置检查，后到的一方在冲突后走 DO UPDATE；条件不满足时不更新、不返回行，注册失败。
			err = tx.QueryRow(ctx, `
				INSERT INTO nodes (node_id, business_line, end_user, label, kind, host_app, capabilities, online, last_seen, gen)
				VALUES ($1, $2, $3, $4, $5, $6, $7, true, $8, 1)
				ON CONFLICT (end_user, node_id) DO UPDATE SET label = $4, kind = $5, host_app = $6, capabilities = $7,
					online = true, last_seen = $8, gen = nodes.gen + 1
				WHERE nodes.business_line = EXCLUDED.business_line AND nodes.end_user = EXCLUDED.end_user
				RETURNING gen`,
				info.NodeID, info.Scope.BusinessLine, info.Scope.EndUser, label, info.Kind, info.HostApp, caps, d.clock.Now(),
			).Scan(&gen)
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("node %s belongs to another scope", info.NodeID)
			}
			return err
		})
		if pg.IsUniqueViolation(err) {
			continue
		}
		if err != nil {
			return "", 0, err
		}
		if gen < 0 {
			return "", 0, fmt.Errorf("register node %s: negative gen", info.NodeID)
		}
		return label, uint64(gen), nil
	}
	return "", 0, fmt.Errorf("register node %s: label contention", info.NodeID)
}

func (d *Directory) SetOffline(ctx context.Context, endUser, nodeID string, gen uint64) error {
	if gen > math.MaxInt64 {
		return node.ErrNotFound
	}
	var exists bool
	err := d.pool.QueryRow(ctx, `
		WITH upd AS (UPDATE nodes SET online = false, last_seen = $4 WHERE end_user = $1 AND node_id = $2 AND gen = $3 RETURNING 1)
		SELECT EXISTS (SELECT 1 FROM nodes WHERE end_user = $1 AND node_id = $2)`, endUser, nodeID, int64(gen), d.clock.Now()).Scan(&exists)
	if err != nil {
		return err
	}
	if !exists {
		return node.ErrNotFound
	}
	return nil
}

const nodeCols = `node_id, business_line, end_user, label, kind, host_app, capabilities, online, last_seen`

func scanNode(r pgx.CollectableRow) (*node.Info, error) {
	n := &node.Info{}
	var caps []byte
	if err := r.Scan(&n.NodeID, &n.Scope.BusinessLine, &n.Scope.EndUser, &n.Label, &n.Kind, &n.HostApp, &caps, &n.Online, &n.LastSeen); err != nil {
		return nil, err
	}
	set := &v1.CapabilitySet{}
	if err := proto.Unmarshal(caps, set); err != nil {
		return nil, err
	}
	n.Capabilities = set.GetCapabilities()
	n.DispatchSelection = set.GetDispatchSelection()
	return n, nil
}

func (d *Directory) Get(ctx context.Context, endUser, nodeID string) (*node.Info, error) {
	rows, err := d.pool.Query(ctx, `SELECT `+nodeCols+` FROM nodes WHERE end_user = $1 AND node_id = $2`, endUser, nodeID)
	if err != nil {
		return nil, err
	}
	n, err := pgx.CollectExactlyOneRow(rows, scanNode)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, node.ErrNotFound
	}
	return n, err
}

func (d *Directory) List(ctx context.Context, scope node.Scope) ([]*node.Info, error) {
	rows, err := d.pool.Query(ctx, `SELECT `+nodeCols+` FROM nodes WHERE business_line = $1 AND end_user = $2 ORDER BY label`,
		scope.BusinessLine, scope.EndUser)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanNode)
}

type Inbox struct {
	pool     *pgxpool.Pool
	notifier *pg.Notifier
}

func NewInbox(pool *pgxpool.Pool, n *pg.Notifier) *Inbox { return &Inbox{pool: pool, notifier: n} }

var _ node.Inbox = (*Inbox)(nil)

// bumpExisting 只更新已有版本，避免迟到的撤回重建已清除的键。
func (in *Inbox) bumpExisting(ctx context.Context, tx pgx.Tx, endUser, nodeID string) error {
	if _, err := tx.Exec(ctx, `
		UPDATE inbox_versions SET version = version + 1 WHERE end_user = $1 AND node_id = $2`, endUser, nodeID); err != nil {
		return err
	}
	return in.notify(ctx, tx, endUser, nodeID)
}

func (in *Inbox) notify(ctx context.Context, tx pgx.Tx, endUser, nodeID string) error {
	key := inboxKey(endUser, nodeID)
	_, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, in.notifier.Channel(pg.TopicInbox, key), key)
	return err
}

func (in *Inbox) Put(ctx context.Context, endUser, nodeID string, inv *v1.DispatchInvoke) error {
	return in.PutItem(ctx, endUser, nodeID, &v1.InboxItem{Item: &v1.InboxItem_Invoke{Invoke: inv}})
}

func (in *Inbox) PutItem(ctx context.Context, endUser, nodeID string, item *v1.InboxItem) error {
	id, sid, _ := node.InboxItemMeta(item)
	payload, err := node.EncodeInboxItem(item)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, in.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, lockEndUserInboxShared, endUser); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO inbox (node_id, call_id, data, ord, session_id, end_user, payload_version)
            VALUES ($1, $2, $3, nextval('inbox_seq'), $4, $5, $6)
			ON CONFLICT DO NOTHING`, nodeID, id, payload.Data, sid, endUser, payload.Version)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			var cur node.InboxPayload
			err := tx.QueryRow(ctx, `SELECT data, payload_version FROM inbox WHERE node_id = $1 AND call_id = $2 AND end_user = $3 FOR UPDATE`, nodeID, id, endUser).Scan(&cur.Data, &cur.Version)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil // 与撤回并发：已被移除，不再放回
			}
			if err != nil {
				return err
			}
			replace, err := cur.ShouldReplace(item)
			if err != nil || !replace {
				return err
			}
			if _, err := tx.Exec(ctx, `UPDATE inbox SET data = $3, session_id = $5 WHERE node_id = $1 AND call_id = $2 AND end_user = $4`, nodeID, id, payload.Data, endUser, sid); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO inbox_versions (node_id, end_user, version) VALUES ($1, $2, 1)
			ON CONFLICT (end_user, node_id) DO UPDATE SET version = inbox_versions.version + 1`, nodeID, endUser); err != nil {
			return err
		}
		return in.notify(ctx, tx, endUser, nodeID)
	})
}

func (in *Inbox) Remove(ctx context.Context, endUser, nodeID, callID string) error {
	return in.remove(ctx, endUser, nodeID, callID, false)
}

func (in *Inbox) RemoveAndDropEmptyVersion(ctx context.Context, endUser, nodeID, callID string) error {
	return in.remove(ctx, endUser, nodeID, callID, true)
}

func (in *Inbox) remove(ctx context.Context, endUser, nodeID, callID string, dropEmptyVersion bool) error {
	return pgx.BeginFunc(ctx, in.pool, func(tx pgx.Tx) error {
		if dropEmptyVersion {
			if _, err := tx.Exec(ctx, lockEndUserInbox, endUser); err != nil {
				return err
			}
		}
		tag, err := tx.Exec(ctx, `DELETE FROM inbox WHERE node_id = $1 AND call_id = $2 AND end_user = $3`, nodeID, callID, endUser)
		if err != nil {
			return err
		}
		if dropEmptyVersion {
			dropped, err := tx.Exec(ctx, `
				DELETE FROM inbox_versions WHERE end_user = $1 AND node_id = $2
				AND NOT EXISTS (SELECT 1 FROM inbox WHERE end_user = $1 AND node_id = $2)`, endUser, nodeID)
			if err != nil {
				return err
			}
			if dropped.RowsAffected() > 0 {
				return in.notify(ctx, tx, endUser, nodeID)
			}
		}
		if tag.RowsAffected() > 0 {
			return in.bumpExisting(ctx, tx, endUser, nodeID)
		}
		return nil
	})
}

func (in *Inbox) version(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, endUser, nodeID string) (uint64, error) {
	var v int64
	err := q.QueryRow(ctx, `SELECT coalesce((SELECT version FROM inbox_versions WHERE node_id = $1 AND end_user = $2), 0)`, nodeID, endUser).Scan(&v)
	if err != nil {
		return 0, err
	}
	if v < 0 {
		return 0, fmt.Errorf("pgnode: negative inbox version")
	}
	return uint64(v), nil
}

func (in *Inbox) Pending(ctx context.Context, endUser, nodeID string) ([]*v1.DispatchInvoke, uint64, error) {
	return node.DirectPending(in.PendingItems(ctx, endUser, nodeID))
}

func (in *Inbox) PendingItems(ctx context.Context, endUser, nodeID string) ([]*v1.InboxItem, uint64, error) {
	var items []*v1.InboxItem
	var version uint64
	// 可重复读事务保证条目与版本号来自同一快照。
	err := pgx.BeginTxFunc(ctx, in.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		v, err := in.version(ctx, tx, endUser, nodeID)
		if err != nil {
			return err
		}
		version = v
		rows, err := tx.Query(ctx, `SELECT data, payload_version FROM inbox WHERE node_id = $1 AND end_user = $2 ORDER BY ord`, nodeID, endUser)
		if err != nil {
			return err
		}
		items, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (*v1.InboxItem, error) {
			var p node.InboxPayload
			if err := r.Scan(&p.Data, &p.Version); err != nil {
				return nil, err
			}
			metrics.RecordInboxPayload(p.Version)
			return p.Decode()
		})
		return err
	})
	return items, version, err
}

func (in *Inbox) Wait(ctx context.Context, endUser, nodeID string, version uint64) error {
	return in.notifier.WaitForNotification(ctx, pg.TopicInbox, inboxKey(endUser, nodeID), func(ctx context.Context) (bool, error) {
		v, err := in.version(ctx, in.pool, endUser, nodeID)
		return v != version, err
	})
}

// inboxKey 用长度前缀消除分隔符歧义；尾部分隔符避免 Notifier 把数字结尾的 Node ID 当成版本。
func inboxKey(endUser, nodeID string) string {
	return fmt.Sprintf("%d:%s%s:", len(endUser), endUser, nodeID)
}

func (in *Inbox) RemoveSession(ctx context.Context, endUser, sessionID string) error {
	sandboxID := capname.SandboxNodeID(sessionID)
	if endUser == "" {
		// 仅在 Session 索引已删的离线恢复中按 Node ID 扫描版本表，删除逐 EndUser 执行。
		rows, err := in.pool.Query(ctx, `
			SELECT end_user FROM inbox WHERE session_id = $1 OR node_id = $2
			UNION SELECT end_user FROM inbox_versions WHERE node_id = $2
			ORDER BY end_user`, sessionID, sandboxID)
		if err != nil {
			return err
		}
		users, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		for _, user := range users {
			if err := in.RemoveSession(ctx, user, sessionID); err != nil {
				return err
			}
		}
		return nil
	}
	return pgx.BeginFunc(ctx, in.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, lockEndUserInbox, endUser); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `DELETE FROM inbox WHERE end_user = $2 AND (session_id = $1 OR node_id = $3) RETURNING node_id`, sessionID, endUser, sandboxID)
		if err != nil {
			return err
		}
		nodes, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		slices.Sort(nodes)
		for _, n := range slices.Compact(nodes) {
			if n == sandboxID {
				continue
			}
			if err := in.bumpExisting(ctx, tx, endUser, n); err != nil {
				return err
			}
		}
		tag, err := tx.Exec(ctx, `DELETE FROM inbox_versions WHERE end_user = $1 AND node_id = $2`, endUser, sandboxID)
		if err != nil || (tag.RowsAffected() == 0 && !slices.Contains(nodes, sandboxID)) {
			return err
		}
		return in.notify(ctx, tx, endUser, sandboxID)
	})
}

// HasSandboxInbox 报告实际库是否还保存该 Session 的独占 Inbox，供删除不变量检查。
func (in *Inbox) HasSandboxInbox(ctx context.Context, sessionID string) (bool, error) {
	var has bool
	err := in.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM inbox WHERE node_id = $1)
		    OR EXISTS (SELECT 1 FROM inbox_versions WHERE node_id = $1)`, capname.SandboxNodeID(sessionID)).Scan(&has)
	return has, err
}

// HasEndUser 报告实际库是否还保存该 EndUser 的 Inbox 调用或版本，供删除不变量检查。
func (in *Inbox) HasEndUser(ctx context.Context, endUser string) (bool, error) {
	var has bool
	err := in.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM inbox WHERE end_user = $1)
		    OR EXISTS (SELECT 1 FROM inbox_versions WHERE end_user = $1)`, endUser).Scan(&has)
	return has, err
}

func (d *Directory) DeleteScope(ctx context.Context, scope node.Scope) ([]string, error) {
	var ids []string
	err := pg.InTx(ctx, d.pool, func(tx pgx.Tx) error {
		// 与登记、Inbox 写入串行，以便同一轮取到待清除的完整键集合。
		if _, err := tx.Exec(ctx, lockEndUserInbox, scope.EndUser); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `DELETE FROM nodes WHERE business_line = $1 AND end_user = $2 RETURNING node_id`,
			scope.BusinessLine, scope.EndUser)
		if err != nil {
			return err
		}
		ids, err = pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		slices.Sort(ids)
		// 版本行不带业务线。保留仍有登记的其他业务线设备，清除已经失去归属的设备 Inbox。
		rows, err = tx.Query(ctx, `
			SELECT node_id FROM inbox WHERE end_user = $1 AND NOT starts_with(node_id, $2)
			UNION SELECT node_id FROM inbox_versions WHERE end_user = $1 AND NOT starts_with(node_id, $2)
			EXCEPT SELECT node_id FROM nodes WHERE end_user = $1
			ORDER BY node_id`, scope.EndUser, capname.SandboxNodePrefix)
		if err != nil {
			return err
		}
		targets, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		if len(targets) == 0 {
			return nil
		}
		for _, sql := range []string{
			`DELETE FROM inbox WHERE end_user = $1 AND node_id = ANY($2)`,
			`DELETE FROM inbox_versions WHERE end_user = $1 AND node_id = ANY($2)`,
		} {
			if _, err := tx.Exec(ctx, sql, scope.EndUser, targets); err != nil {
				return err
			}
		}
		channels, keys := make([]string, 0, len(targets)), make([]string, 0, len(targets))
		for _, id := range targets {
			key := inboxKey(scope.EndUser, id)
			channels = append(channels, d.notifier.Channel(pg.TopicInbox, key))
			keys = append(keys, key)
		}
		_, err = tx.Exec(ctx, `SELECT pg_notify(channel, payload)
			FROM unnest($1::text[], $2::text[]) AS n(channel, payload)`, channels, keys)
		return err
	})
	return ids, err
}
