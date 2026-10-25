package xinli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"sync"
)

var ErrDeleted = errors.New("xinli: end user data has been deleted")

// Owner 是业务数据的归属；不同业务线之间不共享摘要、项目或承诺。
type Owner struct {
	BusinessLine string
	EndUser      string
}

func (o Owner) Validate() error {
	if o.BusinessLine == "" || o.EndUser == "" || strings.ContainsRune(o.BusinessLine+o.EndUser, 0) {
		return errors.New("xinli: business line and end user are required")
	}
	return nil
}

// StorageKey 不保存 EndUser 原值；注销后只保留这个不可逆键，用于拒绝在途写入复活业务数据。
func (o Owner) StorageKey() string {
	h := sha256.Sum256([]byte(o.EndUser))
	return hex.EncodeToString(h[:])
}

// Data 是 xinli 的业务事实，归 EndUser 所有，不是 Session 执行状态的另一个投影。
// 记录编号和 Session 绑定与业务结果一起提交，重启不能重置编号或丢失归属。
type Data struct {
	State
	Next         int                `json:"next_project"`
	NextC        int                `json:"next_commitment"`
	WeekSessions map[string]string  `json:"week_sessions"`
	Seeded       map[string]string  `json:"seeded,omitempty"`
	Receipts     map[string]Receipt `json:"receipts,omitempty"`
	SessionDates map[string]string  `json:"session_dates,omitempty"`
}

// Receipt 与一次 MCP 写入在同一事务提交，响应丢失后仍返回原来的编号与结果。
type Receipt struct {
	Session string `json:"session"`
	Hash    string `json:"hash"`
	Text    string `json:"text"`
}

// ReceiptKey 遵循调用 ID 的 Session 作用域；编码成哈希，避免分隔符或 JSON 键的转义歧义。
func ReceiptKey(sessionID, callID string) string {
	h := sha256.Sum256([]byte(sessionID + "\x00" + callID))
	return hex.EncodeToString(h[:])
}

func NewData() Data {
	return Data{Next: 101, WeekSessions: map[string]string{}, Seeded: map[string]string{}}
}

func (d *Data) Init() {
	if d.Next == 0 {
		d.Next = 101
	}
	if d.WeekSessions == nil {
		d.WeekSessions = map[string]string{}
	}
	if d.Seeded == nil {
		d.Seeded = map[string]string{}
	}
	if d.Receipts == nil {
		d.Receipts = map[string]Receipt{}
	}
	if d.SessionDates == nil {
		d.SessionDates = map[string]string{}
	}
}

// ForgetSession 只清理运行时绑定；已交出的业务摘要不随源 Session 删除（captures.md §9）。
func (d *Data) ForgetSession(sid string) {
	delete(d.SessionDates, sid)
	for id, r := range d.Receipts {
		if r.Session == sid {
			delete(d.Receipts, id)
		}
	}
	for i := range d.Projects {
		if d.Projects[i].Session == sid {
			d.Projects[i].Session = ""
		}
	}
	for week, bound := range d.WeekSessions {
		if bound == sid {
			delete(d.WeekSessions, week)
		}
	}
}

// Store 的 Update 在一个 EndUser 的事务中运行一次决定；失败不写入，决定中不能做网络调用。
// 内存与 PostgreSQL 共用一致性套件，serve、e2e、模拟与评测从 app.Stores 取得实现。
type Store interface {
	Read(context.Context, Owner) (Data, error)
	Update(context.Context, Owner, func(*Data) error) error
	DeleteSession(context.Context, string) error
	DeleteEndUser(context.Context, string, string) error
}

type stored struct {
	data    []byte
	deleted bool
}

type MemStore struct {
	mu   sync.Mutex
	rows map[string]stored
}

func NewMemStore() *MemStore { return &MemStore{rows: map[string]stored{}} }

func dataFrom(b []byte) (Data, error) {
	d := NewData()
	if len(b) > 0 {
		if err := json.Unmarshal(b, &d); err != nil {
			return Data{}, errors.New("xinli: stored business data is invalid")
		}
	}
	d.Init()
	return d, nil
}

func ownerKey(o Owner) string { return o.BusinessLine + "\x00" + o.StorageKey() }

func (s *MemStore) Read(ctx context.Context, o Owner) (Data, error) {
	if err := o.Validate(); err != nil {
		return Data{}, err
	}
	if err := ctx.Err(); err != nil {
		return Data{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.rows[ownerKey(o)]
	if r.deleted {
		return Data{}, ErrDeleted
	}
	return dataFrom(r.data)
}

func (s *MemStore) Update(ctx context.Context, o Owner, decide func(*Data) error) error {
	if err := o.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.rows[ownerKey(o)]
	if r.deleted {
		return ErrDeleted
	}
	d, err := dataFrom(r.data)
	if err != nil {
		return err
	}
	if err := decide(&d); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	b, err := json.Marshal(d)
	if err != nil {
		return errors.New("xinli: business data could not be encoded")
	}
	s.rows[ownerKey(o)] = stored{data: b}
	return nil
}

func (s *MemStore) DeleteSession(ctx context.Context, sid string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, r := range s.rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		if r.deleted {
			continue
		}
		d, err := dataFrom(r.data)
		if err != nil {
			return err
		}
		d.ForgetSession(sid)
		b, err := json.Marshal(d)
		if err != nil {
			return err
		}
		s.rows[k] = stored{data: b}
	}
	return nil
}

func (s *MemStore) DeleteEndUser(ctx context.Context, bl, eu string) error {
	o := Owner{BusinessLine: bl, EndUser: eu}
	if err := o.Validate(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows[ownerKey(o)] = stored{deleted: true}
	return nil
}
