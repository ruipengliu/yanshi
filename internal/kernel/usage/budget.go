package usage

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
)

var (
	ErrBudgetExceeded   = tracing.NewError("budget_exceeded", "execution budget exceeded")
	ErrBudgetNotFound   = tracing.NewError("budget_not_found", "execution budget or reservation not found")
	ErrBudgetConflict   = tracing.NewError("budget_conflict", "execution budget parameters conflict")
	ErrBudgetTransition = tracing.NewError("budget_transition", "invalid execution budget transition")
	ErrBudgetDeleted    = tracing.NewError("budget_deleted", "execution budget owner deleted")
)

type ReservationState string

const (
	BudgetReserved          ReservationState = "reserved"
	BudgetSettled           ReservationState = "settled"
	BudgetReleasedUnstarted ReservationState = "released_unstarted"
	BudgetUnknownHeld       ReservationState = "unknown_held"
)

type BudgetKey struct{ BusinessLine, EndUser, RootExecID string }

func (k BudgetKey) Valid() bool { return k.BusinessLine != "" && k.EndUser != "" && k.RootExecID != "" }

type ExecutionBudget struct {
	BudgetKey
	RootSessionID              string
	Limits, Consumed, Reserved map[string]int64
	CreatedAt, UpdatedAt       time.Time
}

type BudgetReservationKey struct {
	BudgetKey
	EffectID, Dimension string
}

// BudgetOrigin 由内核在预留时冻结，用于跨分片核验提案是否仍可接受。旧记录无此证明。
type BudgetOrigin struct {
	ExecID, ReceiptID, Digest string
	ExecEpoch, StateRev       uint64
}

// BudgetCheckInterval 仅控制重复核对频率，绝不表示预留到期。
const BudgetCheckInterval = 30 * time.Second

type BudgetReserveRequest struct {
	Origin BudgetOrigin
	BudgetReservationKey
	SessionID string
	Amount    int64
	At        time.Time
}

type BudgetReservation struct {
	Origin BudgetOrigin
	BudgetReservationKey
	SessionID                     string
	ReservedAmount, SettledAmount int64
	State                         ReservationState
	CreatedAt, UpdatedAt          time.Time
}

type BudgetStore interface {
	InitBudget(ctx context.Context, bl, eu, rootExecID, rootSessionID string, limits map[string]int64, at time.Time) error
	GetBudget(ctx context.Context, bl, eu, rootExecID string) (ExecutionBudget, error)
	Reserve(context.Context, BudgetReserveRequest) (BudgetReservation, error)
	// ReserveBatch 保证一个树内的整批预留原子提交，失败时不会留下半套预留。
	ReserveBatch(context.Context, []BudgetReserveRequest) ([]BudgetReservation, error)
	GetReservation(context.Context, BudgetReservationKey) (BudgetReservation, error)
	OpenReservations(context.Context, BudgetKey) ([]BudgetReservation, error)
	// ClaimBudgetChecks 仅认领未结预留。认领者宕机后自动重新可见，终态随账本转移出队。
	ClaimBudgetChecks(context.Context, time.Time, int) ([]BudgetReservation, error)
	ListReservations(ctx context.Context, key BudgetKey, effectID string) ([]BudgetReservation, error)
	Settle(context.Context, BudgetReservationKey, int64, time.Time) (BudgetReservation, error)
	ReleaseUnstarted(context.Context, BudgetReservationKey, time.Time) (BudgetReservation, error)
	MarkUnknown(context.Context, BudgetReservationKey, time.Time) (BudgetReservation, error)
	DeleteSessionForEndUser(ctx context.Context, endUser, sessionID string) error
	DeleteEndUser(ctx context.Context, bl, eu string) error
	HasSessionForEndUser(ctx context.Context, endUser, sessionID string) (bool, error)
	HasEndUser(ctx context.Context, bl, eu string) (bool, error)
}

func BudgetTime(at time.Time) time.Time { return at.UTC().Truncate(time.Microsecond) }

func NewExecutionBudget(k BudgetKey, sid string, limits map[string]int64, at time.Time) (ExecutionBudget, error) {
	if !k.Valid() || sid == "" || at.IsZero() {
		return ExecutionBudget{}, ErrBudgetConflict
	}
	for dim, limit := range limits {
		if dim == "" || limit < 0 {
			return ExecutionBudget{}, ErrBudgetConflict
		}
	}
	at = BudgetTime(at)
	limitsCopy := make(map[string]int64, len(limits))
	maps.Copy(limitsCopy, limits)
	return ExecutionBudget{BudgetKey: k, RootSessionID: sid, Limits: limitsCopy,
		Consumed: map[string]int64{}, Reserved: map[string]int64{}, CreatedAt: at, UpdatedAt: at}, nil
}

func (b ExecutionBudget) Clone() ExecutionBudget {
	b.Limits, b.Consumed, b.Reserved = maps.Clone(b.Limits), maps.Clone(b.Consumed), maps.Clone(b.Reserved)
	return b
}

func ValidateBudgetBatch(reqs []BudgetReserveRequest) error {
	if len(reqs) == 0 {
		return ErrBudgetConflict
	}
	seen := make(map[BudgetReservationKey]bool, len(reqs))
	for _, r := range reqs {
		if !r.Valid() || r.BudgetKey != reqs[0].BudgetKey || r.EffectID == "" ||
			r.Dimension == "" || r.SessionID == "" || r.Amount <= 0 || r.At.IsZero() || seen[r.BudgetReservationKey] {
			return ErrBudgetConflict
		}
		seen[r.BudgetReservationKey] = true
	}
	return nil
}

// Reserve 更新已独占的树预算。重放返回原预留，即使它已结清或释放。
func (b *ExecutionBudget) Reserve(req BudgetReserveRequest, prior BudgetReservation) (BudgetReservation, error) {
	if prior.State != "" {
		if prior.SessionID != req.SessionID || prior.ReservedAmount != req.Amount ||
			prior.Origin != (BudgetOrigin{}) && prior.Origin != req.Origin {
			return BudgetReservation{}, ErrBudgetConflict
		}
		return prior, nil
	}
	dim := req.Dimension
	remaining := b.Limits[dim] - b.Consumed[dim]
	if remaining < req.Amount || remaining-req.Amount < b.Reserved[dim] {
		return BudgetReservation{}, ErrBudgetExceeded
	}
	at := BudgetTime(req.At)
	b.Reserved[dim] += req.Amount
	b.UpdatedAt = at
	return BudgetReservation{Origin: req.Origin, BudgetReservationKey: req.BudgetReservationKey, SessionID: req.SessionID,
		ReservedAmount: req.Amount, State: BudgetReserved, CreatedAt: at, UpdatedAt: at}, nil
}

// Transition 更新已独占的树预算与预留。未知期间继续占用全部原额度。
func (b *ExecutionBudget) Transition(r BudgetReservation, next ReservationState, actual int64, at time.Time) (BudgetReservation, error) {
	if r.State == "" {
		return r, ErrBudgetNotFound
	}
	if r.State == next {
		if next == BudgetSettled && r.SettledAmount != actual {
			return r, ErrBudgetConflict
		}
		return r, nil
	}
	if r.State != BudgetReserved && (r.State != BudgetUnknownHeld || next != BudgetSettled) {
		return r, ErrBudgetTransition
	}
	dim := r.Dimension
	switch next {
	case BudgetSettled:
		if actual < 0 || actual > math.MaxInt64-b.Consumed[dim] {
			return r, ErrBudgetConflict
		}
		b.Consumed[dim] += actual
		r.SettledAmount = actual
	case BudgetReleasedUnstarted, BudgetUnknownHeld:
	default:
		return r, ErrBudgetTransition
	}
	if next != BudgetUnknownHeld {
		b.Reserved[dim] -= r.ReservedAmount
	}
	r.State, r.UpdatedAt = next, BudgetTime(at)
	b.UpdatedAt = r.UpdatedAt
	return r, nil
}

// ProtectBudgets 在完整路由之上复查注销与 Session 墓碑。
func ProtectBudgets(store BudgetStore, d lifecycle.Deletions) BudgetStore {
	return protectedBudgets{BudgetStore: store, deletions: d}
}

// UnprotectBudgets 供分片装配和模拟在底层之上重新安装唯一的删除屏障。
func UnprotectBudgets(store BudgetStore) BudgetStore {
	if p, ok := store.(protectedBudgets); ok {
		return p.BudgetStore
	}
	return store
}

type protectedBudgets struct {
	BudgetStore
	deletions lifecycle.Deletions
}

func (p protectedBudgets) recheck(ctx context.Context, k BudgetKey, sessions map[string]bool, writeErr error) error {
	post := context.WithoutCancel(ctx)
	gone, err := lifecycle.RecheckEndUser(post, p.deletions, k.BusinessLine, k.EndUser, func(ctx context.Context, _ *lifecycle.EndUserTombstone) error {
		return p.DeleteEndUser(ctx, k.BusinessLine, k.EndUser)
	})
	if gone {
		return errors.Join(ErrBudgetDeleted, writeErr, err)
	}
	err = errors.Join(writeErr, err)
	for _, sid := range slices.Sorted(maps.Keys(sessions)) {
		gone, checkErr := lifecycle.Recheck(post, p.deletions, sid, func(ctx context.Context) error {
			return p.DeleteSessionForEndUser(ctx, k.EndUser, sid)
		})
		if gone {
			err = errors.Join(err, ErrBudgetDeleted)
		}
		err = errors.Join(err, checkErr)
	}
	return err
}

func (p protectedBudgets) InitBudget(ctx context.Context, bl, eu, root, sid string, limits map[string]int64, at time.Time) error {
	if err := txscope.RequireOutside(ctx); err != nil {
		return err
	}
	err := p.BudgetStore.InitBudget(ctx, bl, eu, root, sid, limits, at)
	return p.recheck(ctx, BudgetKey{bl, eu, root}, map[string]bool{sid: true}, err)
}

func (p protectedBudgets) Reserve(ctx context.Context, req BudgetReserveRequest) (BudgetReservation, error) {
	rows, err := p.ReserveBatch(ctx, []BudgetReserveRequest{req})
	if err != nil {
		return BudgetReservation{}, err
	}
	return rows[0], nil
}

func (p protectedBudgets) ReserveBatch(ctx context.Context, reqs []BudgetReserveRequest) ([]BudgetReservation, error) {
	if err := txscope.RequireOutside(ctx); err != nil {
		return nil, err
	}
	if err := ValidateBudgetBatch(reqs); err != nil {
		return nil, err
	}
	rows, err := p.BudgetStore.ReserveBatch(ctx, reqs)
	sessions := make(map[string]bool)
	for _, req := range reqs {
		sessions[req.SessionID] = true
	}
	return rows, p.recheck(ctx, reqs[0].BudgetKey, sessions, err)
}

func (p protectedBudgets) Settle(ctx context.Context, k BudgetReservationKey, actual int64, at time.Time) (BudgetReservation, error) {
	if err := txscope.RequireOutside(ctx); err != nil {
		return BudgetReservation{}, err
	}
	r, err := p.BudgetStore.Settle(ctx, k, actual, at)
	return r, p.recheck(ctx, k.BudgetKey, map[string]bool{r.SessionID: true}, err)
}

func (p protectedBudgets) ReleaseUnstarted(ctx context.Context, k BudgetReservationKey, at time.Time) (BudgetReservation, error) {
	if err := txscope.RequireOutside(ctx); err != nil {
		return BudgetReservation{}, err
	}
	r, err := p.BudgetStore.ReleaseUnstarted(ctx, k, at)
	return r, p.recheck(ctx, k.BudgetKey, map[string]bool{r.SessionID: true}, err)
}

func (p protectedBudgets) MarkUnknown(ctx context.Context, k BudgetReservationKey, at time.Time) (BudgetReservation, error) {
	if err := txscope.RequireOutside(ctx); err != nil {
		return BudgetReservation{}, err
	}
	r, err := p.BudgetStore.MarkUnknown(ctx, k, at)
	return r, p.recheck(ctx, k.BudgetKey, map[string]bool{r.SessionID: true}, err)
}
