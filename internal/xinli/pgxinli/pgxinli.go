// Package pgxinli 保存 xinli 的业务结果。每个事务只锁定一个 EndUser，业务决定不持有进程锁。
package pgxinli

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"yanshi/internal/xinli"
)

type Store struct{ Pool *pgxpool.Pool }

var _ xinli.Store = Store{}

func decode(b []byte) (xinli.Data, error) {
	d := xinli.NewData()
	if err := json.Unmarshal(b, &d); err != nil {
		return xinli.Data{}, errors.New("xinli: stored business data is invalid")
	}
	d.Init()
	return d, nil
}

func (s Store) Read(ctx context.Context, o xinli.Owner) (xinli.Data, error) {
	if err := o.Validate(); err != nil {
		return xinli.Data{}, err
	}
	var b []byte
	var deleted bool
	err := s.Pool.QueryRow(ctx, `SELECT data, deleted FROM xinli_users WHERE business_line=$1 AND end_user_hash=$2`, o.BusinessLine, o.StorageKey()).Scan(&b, &deleted)
	if errors.Is(err, pgx.ErrNoRows) {
		return xinli.NewData(), nil
	}
	if err != nil {
		return xinli.Data{}, err
	}
	if deleted {
		return xinli.Data{}, xinli.ErrDeleted
	}
	return decode(b)
}

func (s Store) Update(ctx context.Context, o xinli.Owner, decide func(*xinli.Data) error) error {
	if err := o.Validate(); err != nil {
		return err
	}
	return s.update(ctx, o.BusinessLine, o.StorageKey(), decide)
}

func (s Store) update(ctx context.Context, bl, key string, decide func(*xinli.Data) error) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO xinli_users (business_line,end_user_hash) VALUES ($1,$2) ON CONFLICT DO NOTHING`, bl, key); err != nil {
			return err
		}
		var b []byte
		var deleted bool
		if err := tx.QueryRow(ctx, `SELECT data,deleted FROM xinli_users WHERE business_line=$1 AND end_user_hash=$2 FOR UPDATE`, bl, key).Scan(&b, &deleted); err != nil {
			return err
		}
		if deleted {
			return xinli.ErrDeleted
		}
		d, err := decode(b)
		if err != nil {
			return err
		}
		if err := decide(&d); err != nil {
			return err
		}
		b, err = json.Marshal(d)
		if err != nil {
			return errors.New("xinli: business data could not be encoded")
		}
		_, err = tx.Exec(ctx, `UPDATE xinli_users SET data=$3 WHERE business_line=$1 AND end_user_hash=$2`, bl, key, b)
		return err
	})
}

// DeleteSession 是 Janitor 的离线路径；逐个 EndUser 清理运行时绑定，不级联删除业务摘要。
func (s Store) DeleteSession(ctx context.Context, sid string) error {
	rows, err := s.Pool.Query(ctx, `SELECT business_line,end_user_hash FROM xinli_users WHERE NOT deleted AND
		(jsonb_path_exists(data, '$.projects[*] ? (@.session == $sid)', jsonb_build_object('sid',$1::text)) OR
		 jsonb_path_exists(data, '$.receipts.* ? (@.session == $sid)', jsonb_build_object('sid',$1::text)) OR
		 COALESCE(data->'session_dates','{}'::jsonb) ? $1 OR
		 EXISTS (SELECT 1 FROM jsonb_each_text(COALESCE(data->'week_sessions','{}'::jsonb)) x WHERE x.value=$1))`, sid)
	if err != nil {
		return err
	}
	type key struct{ bl, hash string }
	keys, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (key, error) {
		var k key
		err := r.Scan(&k.bl, &k.hash)
		return k, err
	})
	if err != nil {
		return err
	}
	for _, k := range keys {
		if err := s.update(ctx, k.bl, k.hash, func(d *xinli.Data) error { d.ForgetSession(sid); return nil }); err != nil && !errors.Is(err, xinli.ErrDeleted) {
			return err
		}
	}
	return nil
}

func (s Store) DeleteEndUser(ctx context.Context, bl, eu string) error {
	o := xinli.Owner{BusinessLine: bl, EndUser: eu}
	if err := o.Validate(); err != nil {
		return err
	}
	_, err := s.Pool.Exec(ctx, `INSERT INTO xinli_users (business_line,end_user_hash,data,deleted) VALUES ($1,$2,'{}',true)
		ON CONFLICT (business_line,end_user_hash) DO UPDATE SET data='{}',deleted=true`, bl, o.StorageKey())
	return err
}
