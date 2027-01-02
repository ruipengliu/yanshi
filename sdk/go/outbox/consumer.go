package outbox

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"google.golang.org/protobuf/proto"
)

type TransitionKind string

const (
	TookHead          TransitionKind = "head"
	Recovered         TransitionKind = "recovered"
	CommittedPage     TransitionKind = "follow"
	EpochChanged      TransitionKind = "epoch"
	CursorExpired     TransitionKind = "expired"
	PartitionRetired  TransitionKind = "retire"
	ConfirmedDeletion TransitionKind = "gone"
)

type Transition struct {
	Kind      TransitionKind
	Partition PartitionKey
	Round     uint64
	SessionID string
}

type Options struct {
	PageSize         int
	PollInterval     time.Duration
	DiscoverInterval time.Duration
	// Observe reports state transitions after commit; durable checkpoints remain authoritative if a response is lost.
	Observe func(Transition)
}

type Consumer struct {
	source     Source
	accounts   Accounts
	store      CheckpointStore
	opts       Options
	active     map[PartitionKey]*v1.OutboxPartition
	topology   string
	discoverAt time.Time
	retry      map[PartitionKey]backoff
}

type backoff struct {
	at    time.Time
	delay time.Duration
}

func NewConsumer(source Source, accounts Accounts, store CheckpointStore, opts Options) (*Consumer, error) {
	if source == nil || accounts == nil || store == nil || opts.PageSize < 0 || opts.PageSize > 200 ||
		opts.PollInterval < 0 || opts.DiscoverInterval < 0 {
		return nil, errors.New("outbox: invalid consumer options")
	}
	if opts.PageSize == 0 {
		opts.PageSize = defaultPageSize
	}
	if opts.PollInterval == 0 {
		opts.PollInterval = 250 * time.Millisecond
	}
	if opts.DiscoverInterval == 0 {
		opts.DiscoverInterval = 5 * time.Second
	}
	return &Consumer{source: source, accounts: accounts, store: store, opts: opts,
		retry: make(map[PartitionKey]backoff)}, nil
}

// Run advances consumption until ctx ends or the server permanently rejects a request; transient failures back off per partition.
func (c *Consumer) Run(ctx context.Context) error {
	ticker := time.NewTicker(c.opts.PollInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		_, err := c.Cycle(ctx)
		if permanentHTTP(err) {
			return err
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	return ctx.Err()
}

func permanentHTTP(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, child := range joined.Unwrap() {
			if permanentHTTP(child) {
				return true
			}
		}
	}
	var response *httpError
	return errors.As(err, &response) && response.status >= 400 && response.status < 500 &&
		response.status != http.StatusTooManyRequests && response.status != http.StatusRequestTimeout
}

// Cycle advances each available partition once in parallel and returns the number of atomically accepted envelopes.
// A Consumer must be driven by a single run loop.
func (c *Consumer) Cycle(ctx context.Context) (int, error) {
	now := time.Now()
	if !now.Before(c.discoverAt) {
		if err := c.discover(ctx); err != nil {
			return 0, err
		}
		c.discoverAt = time.Now().Add(c.opts.DiscoverInterval)
	}
	type result struct {
		key PartitionKey
		n   int
		t   Transition
		err error
	}
	done := make(chan result, len(c.active))
	started := 0
	for key, part := range c.active {
		if part.GetStatus() != v1.OutboxPartitionStatus_OUTBOX_PARTITION_STATUS_READY || now.Before(c.retry[key].at) {
			continue
		}
		started++
		go func() {
			n, transition, err := c.advance(ctx, key, part)
			done <- result{key: key, n: n, t: transition, err: err}
		}()
	}
	var count int
	var failures []error
	for range started {
		r := <-done
		count += r.n
		if r.err != nil {
			b := c.retry[r.key]
			b.delay = min(5*time.Second, max(c.opts.PollInterval, 2*b.delay))
			b.at = time.Now().Add(b.delay)
			c.retry[r.key] = b
			failures = append(failures, r.err)
			continue
		}
		delete(c.retry, r.key)
		if r.t.Kind == CursorExpired || r.t.Kind == EpochChanged || r.t.Kind == PartitionRetired {
			c.discoverAt = time.Time{}
		}
		c.observe(r.t)
	}
	return count, errors.Join(failures...)
}

func (c *Consumer) discover(ctx context.Context) error {
	view, err := c.source.Discover(ctx)
	if err != nil {
		return err
	}
	if view.GetTopologyVersion() == "" || len(view.GetPartitions()) == 0 ||
		view.GetSinglePartition() != (len(view.GetPartitions()) == 1) {
		return errors.New("outbox: invalid discovery")
	}
	active := make(map[PartitionKey]*v1.OutboxPartition, len(view.GetPartitions()))
	for _, part := range view.GetPartitions() {
		key := PartitionKey{Handle: part.GetHandle(), Single: view.GetSinglePartition()}
		ready := part.GetStatus() == v1.OutboxPartitionStatus_OUTBOX_PARTITION_STATUS_READY
		unavailable := part.GetStatus() == v1.OutboxPartitionStatus_OUTBOX_PARTITION_STATUS_UNAVAILABLE
		if !validHandle(key.Handle) || active[key] != nil || (!ready && !unavailable) || ready != (part.GetRecoveryToken() != "") {
			return errors.New("outbox: invalid partition discovery")
		}
		active[key] = part
	}
	if c.topology != view.GetTopologyVersion() {
		keys, err := c.store.Partitions(ctx)
		if err != nil {
			return err
		}
		for _, key := range keys {
			if active[key] != nil {
				continue
			}
			p, err := c.store.Load(ctx, key)
			if err != nil {
				return err
			}
			if p.Phase != "" {
				next := Checkpoint{Round: p.Round}
				if err := c.save(ctx, key, p, next, nil); err != nil {
					return err
				}
				c.observe(Transition{Kind: PartitionRetired, Partition: key, Round: p.Round})
			}
			delete(c.retry, key)
		}
	}
	c.active, c.topology = active, view.GetTopologyVersion()
	return nil
}

func (c *Consumer) observe(t Transition) {
	if t.Kind != "" && c.opts.Observe != nil {
		c.opts.Observe(t)
	}
}

func (c *Consumer) advance(ctx context.Context, key PartitionKey, part *v1.OutboxPartition) (int, Transition, error) {
	p, err := c.store.Load(ctx, key)
	if err != nil {
		return 0, Transition{}, err
	}
	t := Transition{Partition: key, Round: p.Round}
	var n int
	switch p.Phase {
	case "":
		t.Kind, t.Round = TookHead, p.Round+1
		err = c.save(ctx, key, p, Checkpoint{Round: t.Round, Phase: Scan, Head: part.GetRecoveryToken()}, nil)
	case Scan:
		t.Kind, t.SessionID, err = c.scan(ctx, key, p)
	case Confirm:
		t.Kind, t.SessionID, err = c.confirm(ctx, key, p)
	case Follow:
		t.Kind = CommittedPage
		n, err = c.follow(ctx, key, p)
	default:
		err = errors.New("outbox: invalid checkpoint phase")
	}
	switch {
	case errors.Is(err, ErrEpoch):
		t.Kind = EpochChanged
	case errors.Is(err, ErrExpired):
		t.Kind = CursorExpired
	case errors.Is(err, ErrPartition):
		t.Kind = PartitionRetired
	default:
		return n, t, err
	}
	return 0, t, c.save(ctx, key, p, Checkpoint{Round: p.Round}, nil)
}

func (c *Consumer) save(ctx context.Context, key PartitionKey, old, next Checkpoint, apply func(Tx) error) error {
	next.Revision = old.Revision + 1
	return c.store.Update(ctx, key, old.Revision, func(tx Tx) error {
		if apply != nil {
			if err := apply(tx); err != nil {
				return err
			}
		}
		// Update may retry after transaction rollback; never leak mutable state touched by a previous attempt into the next.
		checkpoint := next
		checkpoint.Pending = slices.Clone(next.Pending)
		return tx.Save(checkpoint)
	})
}

func (c *Consumer) follow(ctx context.Context, key PartitionKey, p Checkpoint) (int, error) {
	page, err := c.source.Read(ctx, key.Handle, p.Cursor, c.opts.PageSize)
	if err != nil {
		return 0, err
	}
	if err := validatePage(page, "", nil, c.opts.PageSize); err != nil {
		return 0, err
	}
	next := p
	next.Cursor = page.GetNextToken()
	n := 0
	err = c.save(ctx, key, p, next, func(tx Tx) error {
		n = 0
		for _, e := range page.GetEvents() {
			first, err := tx.ClaimEnvelope(e.GetEnvelopeId())
			if err != nil {
				return err
			}
			if !first {
				continue
			}
			state, err := tx.Session(e.GetSessionId())
			if err != nil {
				return err
			}
			deletion := e.GetKind() == "session_deleted"
			if !state.Gone || deletion {
				if err := tx.ApplyEnvelope(proto.CloneOf(e)); err != nil {
					return err
				}
			}
			state.Gone = state.Gone || deletion
			if err := tx.SaveSession(e.GetSessionId(), state); err != nil {
				return err
			}
			n++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

func nextID(id, previous string) error {
	if id != "" && id <= previous {
		return errors.New("outbox: pagination did not advance")
	}
	return nil
}
