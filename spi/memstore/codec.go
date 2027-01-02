package memstore

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type walOp uint8

const (
	walOpAppend walOp = iota + 1
	walOpDeleteLog
	walOpStageArchive
	walOpCommitArchive
	walOpFenceArchive
	walOpReclaimArchive
	walOpCompleteArchiveDel
	walOpDeleteArchive
	walOpInsertEffect
	walOpUpdateEffect
	walOpClaimEffects
	walOpPutProposal
	walOpDeleteEffects
	walOpSessionCommit
	walOpQueueEnqueue
	walOpQueueRemove
	walOpQueueClaim
	walOpQueueRenew
	walOpQueuePark
	walOpQueueRelease
	walOpOutboxMaintain
	walOpOutboxRotate
	walOpOutboxDeleteSession
	walOpConfirmCreation
	walOpMarkSession
	walOpCompleteSession
	walOpCreateDelRequest
	walOpPutEndUser
	walOpDeleteEndUser
	walOpPutSession
	walOpDeleteSession
	walOpPutArtifact
	walOpBlockArtifacts
	walOpDeleteArtifact
	walOpPutSnapshot
	walOpDeleteSnapshot
	walOpBackfillInput
	walOpDeleteInputIndex
	walOpBackfillInter
	walOpDeleteInterIndex
	walOpPutNode
	walOpDeleteNodesEU
	walOpPutInbox
	walOpAckInbox
	walOpRemoveInboxSession
)

type walAppend struct {
	Scope       storage.Scope
	ExpectedSeq uint64
	Wake        *storage.Wake
	Outbox      []storage.OutboxEnvelope
	Events      [][]byte
}

type walCommitArchive struct {
	SessionID     string
	Segment       storage.ArchiveSegment
	SnapshotSeq   uint64
	SnapshotBytes []byte
}

type walFenceArchive struct {
	SessionID string
	Now       time.Time
}

type walReceiptWrite struct {
	Key       storage.Key
	ReceiptID string
	Receipt   storage.EffectReceipt
	CreatedAt time.Time
}

type walUpdateEffect struct {
	Effect   storage.Effect
	Receipts []walReceiptWrite
}

type walClaimEffects struct {
	Keys       []storage.Key
	Now        time.Time
	LeaseUntil time.Time
}

type walSessionCommit struct {
	Scope       storage.Scope
	ExpectedSeq uint64
	Events      [][]byte
	Outbox      []storage.OutboxEnvelope
	Wake        *storage.Wake
	Proposal    *storage.ProposalReceipt
	Effects     map[string]storage.Effect
	EffectList  []storage.Effect
	Receipts    []walReceiptWrite
}

type walQueueEnqueue struct {
	Janitor   bool
	SessionID string
	Wake      storage.Wake
}

type walQueueKey struct {
	Janitor   bool
	SessionID string
}

type walQueueClaim struct {
	Janitor   bool
	SessionID string
	Holder    string
	Token     uint64
	Expires   time.Time
	Now       time.Time
}

type walQueueRenew struct {
	Janitor   bool
	SessionID string
	Token     uint64
	Expires   time.Time
}

type walQueuePark struct {
	Janitor   bool
	SessionID string
	Token     uint64
	Class     storage.WorkClass
	Until     time.Time
	Now       time.Time
}

type walQueueRelease struct {
	Janitor        bool
	SessionID      string
	Token          uint64
	Class          storage.WorkClass
	Done           bool
	HandledThrough uint64
	Now            time.Time
}

type walOutboxMaintain struct {
	Now   time.Time
	Batch int
}

type walMarkSession struct {
	Tombstone storage.SessionTombstone
	Envelope  storage.OutboxEnvelope
}

type walCompleteSession struct {
	SessionID string
	At        time.Time
}

type walBlockArtifacts struct {
	SessionID string
	At        time.Time
}

type walPutSnapshot struct {
	SessionID string
	Seq       uint64
	Data      []byte
}

type walBackfill struct {
	SessionID string
	After     uint64
	Events    [][]byte
}

type walPutNode struct {
	Node              storage.NodeInfo
	CapabilitiesRaw   [][]byte
	DispatchSelectRaw []byte
	Gen               uint64
}

type walPutInbox struct {
	EndUser string
	NodeID  string
	Row     inboxRowJSON
}

type inboxRowJSON struct {
	CallID    string `json:"call_id"`
	SessionID string `json:"session_id"`
	Payload   []byte `json:"payload"`
	Version   uint64 `json:"version"`
}

type walAckInbox struct {
	EndUser   string
	NodeID    string
	CallID    string
	DropEmpty bool
}

type walRemoveInboxSession struct {
	EndUser   string
	SessionID string
}

type walSessionCommitJSON struct {
	Scope       storage.Scope            `json:"scope"`
	ExpectedSeq uint64                   `json:"expected_seq"`
	Events      [][]byte                 `json:"events,omitempty"`
	Outbox      []storage.OutboxEnvelope `json:"outbox,omitempty"`
	Wake        *storage.Wake            `json:"wake,omitempty"`
	Proposal    *storage.ProposalReceipt `json:"proposal,omitempty"`
	Effects     []storage.Effect         `json:"effects,omitempty"`
	Receipts    []walReceiptWrite        `json:"receipts,omitempty"`
}

type snapshotLogJSON struct {
	SessionID string   `json:"session_id"`
	BaseSeq   uint64   `json:"base_seq"`
	Events    [][]byte `json:"events"`
}

type snapshotNodeJSON struct {
	Info              storage.NodeInfo `json:"info"`
	CapabilitiesRaw   [][]byte         `json:"capabilities_raw,omitempty"`
	DispatchSelectRaw []byte           `json:"dispatch_select_raw,omitempty"`
	Gen               uint64           `json:"gen"`
}

type snapshotInboxJSON struct {
	EndUser string         `json:"end_user"`
	NodeID  string         `json:"node_id"`
	Version uint64         `json:"version"`
	Items   []inboxRowJSON `json:"items"`
}

type snapshotEffectReceiptsJSON struct {
	Key      storage.Key                      `json:"key"`
	Receipts map[string]storage.EffectReceipt `json:"receipts"`
}

type snapshotArchiveJSON struct {
	SessionID string                   `json:"session_id"`
	Segments  []storage.ArchiveSegment `json:"segments"`
}

type snapshotQueueItemJSON struct {
	SessionID   string            `json:"session_id"`
	Class       storage.WorkClass `json:"class"`
	User        storage.UserTag   `json:"user"`
	Holder      string            `json:"holder,omitempty"`
	Token       uint64            `json:"token,omitempty"`
	Expires     time.Time         `json:"expires,omitempty"`
	Leased      bool              `json:"leased,omitempty"`
	Dirty       bool              `json:"dirty,omitempty"`
	WakeSeq     uint64            `json:"wake_seq,omitempty"`
	ParkedUntil time.Time         `json:"parked_until,omitempty"`
	ReadyAt     time.Time         `json:"ready_at,omitempty"`
}

func toSnapshotQueueItem(it *queueItem) snapshotQueueItemJSON {
	return snapshotQueueItemJSON{
		SessionID:   it.sessionID,
		Class:       it.class,
		User:        it.user,
		Holder:      it.holder,
		Token:       it.token,
		Expires:     it.expires,
		Leased:      it.leased,
		Dirty:       it.dirty,
		WakeSeq:     it.wakeSeq,
		ParkedUntil: it.parkedUntil,
		ReadyAt:     it.readyAt,
	}
}

func fromSnapshotQueueItem(s snapshotQueueItemJSON) *queueItem {
	return &queueItem{
		sessionID:   s.SessionID,
		class:       s.Class,
		user:        s.User,
		holder:      s.Holder,
		token:       s.Token,
		expires:     s.Expires,
		leased:      s.Leased,
		dirty:       s.Dirty,
		wakeSeq:     s.WakeSeq,
		parkedUntil: s.ParkedUntil,
		readyAt:     s.ReadyAt,
	}
}

type snapshotStateJSON struct {
	Logs               []snapshotLogJSON                               `json:"logs,omitempty"`
	Archives           []snapshotArchiveJSON                           `json:"archives,omitempty"`
	ArchiveObjects     []storage.ArchiveObject                         `json:"archive_objects,omitempty"`
	Effects            []storage.Effect                                `json:"effects,omitempty"`
	EffectReceipts     []snapshotEffectReceiptsJSON                    `json:"effect_receipts,omitempty"`
	Proposals          []storage.ProposalReceipt                       `json:"proposals,omitempty"`
	Tombstones         []storage.SessionTombstone                      `json:"tombstones,omitempty"`
	ConfirmedCreations []string                                        `json:"confirmed_creations,omitempty"`
	DelRequests        []storage.DeletionRequest                       `json:"del_requests,omitempty"`
	EndUsers           []storage.EndUserTombstone                      `json:"end_users,omitempty"`
	Sessions           []storage.SessionRecord                         `json:"sessions,omitempty"`
	Artifacts          []storage.ArtifactMeta                          `json:"artifacts,omitempty"`
	Snapshots          []walPutSnapshot                                `json:"snapshots,omitempty"`
	Nodes              []snapshotNodeJSON                              `json:"nodes,omitempty"`
	Inbox              []snapshotInboxJSON                             `json:"inbox,omitempty"`
	Queue              []snapshotQueueItemJSON                         `json:"queue,omitempty"`
	QueueNext          uint64                                          `json:"queue_next"`
	JanitorQueue       []snapshotQueueItemJSON                         `json:"janitor_queue,omitempty"`
	JanitorQueueNext   uint64                                          `json:"janitor_queue_next"`
	InputState         map[string]storage.InputIndexState              `json:"input_state,omitempty"`
	InputRows          map[string][]storage.InputAcceptance            `json:"input_rows,omitempty"`
	InterWatermark     map[string]uint64                               `json:"inter_watermark,omitempty"`
	InterRows          map[string]map[string]storage.InteractionRecord `json:"inter_rows,omitempty"`
	InterRuns          map[string]map[string]string                    `json:"inter_runs,omitempty"`
	OutboxRows         []outboxRow                                     `json:"outbox_rows,omitempty"`
	OutboxNextOrdinal  uint64                                          `json:"outbox_next_ordinal"`
	OutboxNextWM       uint64                                          `json:"outbox_next_wm"`
	OutboxState        outboxStreamState                               `json:"outbox_state"`
	OutboxCheckpoints  []outboxCheckpoint                              `json:"outbox_checkpoints,omitempty"`
}

func encodeWALPayload(v any) ([]byte, error) {
	switch x := v.(type) {
	case walSessionCommit:
		js := walSessionCommitJSON{
			Scope:       x.Scope,
			ExpectedSeq: x.ExpectedSeq,
			Events:      x.Events,
			Outbox:      x.Outbox,
			Wake:        x.Wake,
			Proposal:    x.Proposal,
			Effects:     x.EffectList,
			Receipts:    x.Receipts,
		}
		return json.Marshal(js)
	default:
		return json.Marshal(v)
	}
}

// ExportSnapshot serializes the entire in-memory Engine state as JSON bytes.
// Snapshot structs are detached under e.mu while JSON encoding runs lock-free.
func (e *Engine) ExportSnapshot() ([]byte, error) {
	e.mu.Lock()
	st, err := e.exportSnapshotLocked()
	e.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return json.Marshal(st)
}

// ImportSnapshot replaces in-memory state from bytes produced by ExportSnapshot.
func (e *Engine) ImportSnapshot(data []byte) error {
	var st snapshotStateJSON
	if err := json.Unmarshal(data, &st); err != nil {
		return fmt.Errorf("memstore: decode snapshot: %w", err)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.importSnapshotLocked(st)
}

// ReplayOp applies a single serialized WAL frame payload onto the Engine.
func (e *Engine) ReplayOp(op uint8, payload []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.replayOpLocked(walOp(op), payload)
}

// SnapshotStats returns read-only counts for operational diagnostics.
func (e *Engine) SnapshotStats() SnapshotStats {
	e.mu.Lock()
	defer e.mu.Unlock()
	st := SnapshotStats{
		Sessions:   int64(len(e.sessions)),
		OutboxRows: int64(len(e.outboxRows)),
	}
	for _, obj := range e.archiveObjects {
		switch obj.State {
		case storage.ArchiveObjectStaging:
			st.ArchiveStaging++
		case storage.ArchiveObjectActive:
			st.ArchiveActive++
		case storage.ArchiveObjectObsolete:
			st.ArchiveObsolete++
		}
	}
	return st
}

func encodeNodeProto(info storage.NodeInfo) (capsRaw [][]byte, selRaw []byte, err error) {
	if len(info.Capabilities) > 0 {
		capsRaw = make([][]byte, len(info.Capabilities))
		for i, c := range info.Capabilities {
			b, err := v1.MarshalCapabilitySpec(c)
			if err != nil {
				return nil, nil, err
			}
			capsRaw[i] = b
		}
	}
	if info.DispatchSelection != nil {
		selRaw, err = v1.MarshalDispatchSelection(info.DispatchSelection)
		if err != nil {
			return nil, nil, err
		}
	}
	return capsRaw, selRaw, nil
}

func decodeNodeProto(info *storage.NodeInfo, capsRaw [][]byte, selRaw []byte) error {
	if len(capsRaw) > 0 {
		caps := make([]*v1.CapabilitySpec, len(capsRaw))
		for i, b := range capsRaw {
			c, err := v1.UnmarshalCapabilitySpec(b)
			if err != nil {
				return err
			}
			caps[i] = c
		}
		info.Capabilities = caps
	}
	if len(selRaw) > 0 {
		sel, err := v1.UnmarshalDispatchSelection(selRaw)
		if err != nil {
			return err
		}
		info.DispatchSelection = sel
	}
	return nil
}

func (e *Engine) persistNodeLocked(info storage.NodeInfo, gen uint64) error {
	if err := errIfClosed(e.closed); err != nil {
		return err
	}
	if e.wal == nil {
		return nil
	}
	capsRaw, selRaw, err := encodeNodeProto(info)
	if err != nil {
		return err
	}
	rec := walPutNode{Node: info, CapabilitiesRaw: capsRaw, DispatchSelectRaw: selRaw, Gen: gen}
	rec.Node.Capabilities = nil
	rec.Node.DispatchSelection = nil
	return e.persistLocked(walOpPutNode, rec)
}

func (e *Engine) replayOpLocked(op walOp, payload []byte) error {
	switch op {
	case walOpAppend:
		var m walAppend
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		evs := make([]*v1.Event, len(m.Events))
		for i, b := range m.Events {
			ev, err := v1.UnmarshalEvent(b)
			if err != nil {
				return err
			}
			evs[i] = ev
		}
		e.applyAppendLocked(m.Scope, m.ExpectedSeq, m.Wake, m.Outbox, evs)
	case walOpDeleteLog:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		delete(e.logs, sid)
	case walOpStageArchive:
		var obj storage.ArchiveObject
		if err := json.Unmarshal(payload, &obj); err != nil {
			return err
		}
		e.putArchiveObjectLocked(obj)
	case walOpCommitArchive:
		var m walCommitArchive
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		e.applyCommitArchiveLocked(m.SessionID, m.Segment, m.SnapshotSeq, m.SnapshotBytes)
	case walOpFenceArchive:
		var m walFenceArchive
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		e.applyFenceArchiveLocked(m.SessionID, m.Now)
	case walOpReclaimArchive:
		var now time.Time
		if err := json.Unmarshal(payload, &now); err != nil {
			return err
		}
		e.applyReclaimArchiveLocked(now, 0)
	case walOpCompleteArchiveDel:
		var key string
		if err := json.Unmarshal(payload, &key); err != nil {
			return err
		}
		e.deleteArchiveObjectLocked(key)
	case walOpDeleteArchive:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		delete(e.archives, sid)
	case walOpInsertEffect:
		var eff storage.Effect
		if err := json.Unmarshal(payload, &eff); err != nil {
			return err
		}
		e.effects[eff.Key] = eff
	case walOpUpdateEffect:
		var m walUpdateEffect
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		e.applyEffectWriteLocked(m.Effect, m.Receipts)
	case walOpClaimEffects:
		var m walClaimEffects
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		for _, k := range m.Keys {
			if row, ok := e.effects[k]; ok {
				row.ReconcileClaim++
				row.ReconcileLeaseUntil = m.LeaseUntil
				row.UpdatedAt = m.Now
				e.effects[k] = row
			}
		}
	case walOpPutProposal:
		var rec storage.ProposalReceipt
		if err := json.Unmarshal(payload, &rec); err != nil {
			return err
		}
		e.proposals[[2]string{rec.SessionID, rec.ProposalID}] = rec
	case walOpDeleteEffects:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		e.applyDeleteEffectsLocked(sid)
	case walOpSessionCommit:
		var m walSessionCommitJSON
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		if m.Proposal != nil {
			e.proposals[[2]string{m.Proposal.SessionID, m.Proposal.ProposalID}] = *m.Proposal
		}
		for _, eff := range m.Effects {
			e.effects[eff.Key] = eff
		}
		for _, sr := range m.Receipts {
			if e.effectReceipts[sr.Key] == nil {
				e.effectReceipts[sr.Key] = map[string]storage.EffectReceipt{}
			}
			e.effectReceipts[sr.Key][sr.ReceiptID] = sr.Receipt
		}
		if len(m.Events) > 0 {
			evs := make([]*v1.Event, len(m.Events))
			for i, b := range m.Events {
				ev, err := v1.UnmarshalEvent(b)
				if err != nil {
					return err
				}
				evs[i] = ev
			}
			e.applyAppendLocked(m.Scope, m.ExpectedSeq, m.Wake, m.Outbox, evs)
		}
	case walOpQueueEnqueue:
		var m walQueueEnqueue
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		q := e.queue
		if m.Janitor {
			q = e.janitorQueue
		}
		e.enqueueLocked(q, m.SessionID, m.Wake, 0)
	case walOpQueueRemove:
		var m walQueueKey
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		q := e.queue
		if m.Janitor {
			q = e.janitorQueue
		}
		if it := q.find(m.SessionID); it != nil {
			q.remove(it)
		}
	case walOpQueueClaim:
		var m walQueueClaim
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		q := e.queue
		if m.Janitor {
			q = e.janitorQueue
		}
		if m.Token > q.next {
			q.next = m.Token
		}
		if it := q.find(m.SessionID); it != nil {
			it.leased, it.holder, it.token, it.expires, it.dirty, it.wakeSeq, it.parkedUntil = true, m.Holder, m.Token, m.Expires, false, 0, time.Time{}
		}
	case walOpQueueRenew:
		var m walQueueRenew
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		q := e.queue
		if m.Janitor {
			q = e.janitorQueue
		}
		if it := q.find(m.SessionID); it != nil && it.leased && it.token == m.Token {
			it.expires = m.Expires
		}
	case walOpQueuePark:
		var m walQueuePark
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		q := e.queue
		if m.Janitor {
			q = e.janitorQueue
		}
		if it := q.find(m.SessionID); it != nil && it.leased && it.token == m.Token {
			e.applyQueueParkLocked(q, it, m.Class, m.Until, m.Now)
		}
	case walOpQueueRelease:
		var m walQueueRelease
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		q := e.queue
		if m.Janitor {
			q = e.janitorQueue
		}
		if it := q.find(m.SessionID); it != nil && it.leased && it.token == m.Token {
			e.applyQueueReleaseLocked(q, it, m.Class, m.Done, m.HandledThrough, m.Now)
		}
	case walOpOutboxMaintain:
		var m walOutboxMaintain
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		e.applyOutboxMaintainLocked(m.Now, m.Batch)
	case walOpOutboxRotate:
		var s outboxStreamState
		if err := json.Unmarshal(payload, &s); err != nil {
			return err
		}
		e.outboxState = s
		e.outboxCheckpoints = nil
	case walOpOutboxDeleteSession:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		e.applyOutboxDeleteSessionLocked(sid)
	case walOpConfirmCreation:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		e.confirmedCreations[sid] = true
	case walOpMarkSession:
		var m walMarkSession
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		e.applyMarkSessionLocked(m.Tombstone, m.Envelope)
	case walOpCompleteSession:
		var m walCompleteSession
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		if t := e.tombstones[m.SessionID]; t != nil {
			t.CompletedAt = m.At
		}
	case walOpCreateDelRequest:
		var r storage.DeletionRequest
		if err := json.Unmarshal(payload, &r); err != nil {
			return err
		}
		e.delRequests[r.ID] = &r
	case walOpPutEndUser:
		var b storage.EndUserTombstone
		if err := json.Unmarshal(payload, &b); err != nil {
			return err
		}
		e.euTombstones[[2]string{b.BusinessLine, b.EndUser}] = &b
	case walOpDeleteEndUser:
		var k [2]string
		if err := json.Unmarshal(payload, &k); err != nil {
			return err
		}
		delete(e.euTombstones, k)
	case walOpPutSession:
		var s storage.SessionRecord
		if err := json.Unmarshal(payload, &s); err != nil {
			return err
		}
		e.sessions[s.ID] = &s
	case walOpDeleteSession:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		delete(e.sessions, sid)
	case walOpPutArtifact:
		var a storage.ArtifactMeta
		if err := json.Unmarshal(payload, &a); err != nil {
			return err
		}
		e.artifacts[a.ID] = &a
	case walOpBlockArtifacts:
		var m walBlockArtifacts
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		for id, a := range e.artifacts {
			if a.SessionID == m.SessionID && a.PurgeState != storage.ArtifactPurgePurged && a.BlockedAt.IsZero() {
				cp := *a
				cp.BlockedAt = m.At
				cp.PurgeState = storage.ArtifactPurgeBlocked
				e.artifacts[id] = &cp
			}
		}
	case walOpDeleteArtifact:
		var id string
		if err := json.Unmarshal(payload, &id); err != nil {
			return err
		}
		delete(e.artifacts, id)
	case walOpPutSnapshot:
		var m walPutSnapshot
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		e.snapshots[m.SessionID] = memSnapshotRow{seq: m.Seq, data: m.Data}
	case walOpDeleteSnapshot:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		delete(e.snapshots, sid)
	case walOpBackfillInput:
		var m walBackfill
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		evs := make([]*v1.Event, len(m.Events))
		for i, b := range m.Events {
			ev, err := v1.UnmarshalEvent(b)
			if err != nil {
				return err
			}
			evs[i] = ev
		}
		nextSt, newRows, err := storage.ApplyInputPage(e.inputState[m.SessionID], m.SessionID, m.After, evs)
		if err != nil {
			return err
		}
		e.inputState[m.SessionID] = nextSt
		if len(newRows) > 0 {
			e.inputRows[m.SessionID] = append(e.inputRows[m.SessionID], newRows...)
		}
	case walOpDeleteInputIndex:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		delete(e.inputState, sid)
		delete(e.inputRows, sid)
	case walOpBackfillInter:
		var m walBackfill
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		evs := make([]*v1.Event, len(m.Events))
		for i, b := range m.Events {
			ev, err := v1.UnmarshalEvent(b)
			if err != nil {
				return err
			}
			evs[i] = ev
		}
		e.applyBackfillInterLocked(m.SessionID, m.After, evs)
	case walOpDeleteInterIndex:
		var sid string
		if err := json.Unmarshal(payload, &sid); err != nil {
			return err
		}
		delete(e.interWatermark, sid)
		delete(e.interRows, sid)
		delete(e.interRuns, sid)
	case walOpPutNode:
		var m walPutNode
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		if err := decodeNodeProto(&m.Node, m.CapabilitiesRaw, m.DispatchSelectRaw); err != nil {
			return err
		}
		k := nodeKey{endUser: m.Node.Scope.EndUser, nodeID: m.Node.NodeID}
		e.nodes[k] = &m.Node
		e.nodeGens[k] = m.Gen
	case walOpDeleteNodesEU:
		var k [2]string
		if err := json.Unmarshal(payload, &k); err != nil {
			return err
		}
		e.applyDeleteNodesEULocked(k[0], k[1])
	case walOpPutInbox:
		var m walPutInbox
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		k := nodeKey{endUser: m.EndUser, nodeID: m.NodeID}
		b := e.inbox[k]
		if b == nil {
			b = &inboxBox{}
			e.inbox[k] = b
		}
		row := inboxRow{callID: m.Row.CallID, sessionID: m.Row.SessionID, payload: m.Row.Payload, version: m.Row.Version}
		b.version = row.version
		replaced := false
		for i, existing := range b.items {
			if existing.callID == row.callID {
				b.items[i] = row
				replaced = true
				break
			}
		}
		if !replaced {
			b.items = append(b.items, row)
		}
	case walOpAckInbox:
		var m walAckInbox
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		k := nodeKey{endUser: m.EndUser, nodeID: m.NodeID}
		if b := e.inbox[k]; b != nil {
			b.items = slices.DeleteFunc(b.items, func(r inboxRow) bool { return r.callID == m.CallID })
			if len(b.items) == 0 && (m.DropEmpty || e.nodes[k] == nil) {
				delete(e.inbox, k)
			} else {
				b.version++
			}
		}
	case walOpRemoveInboxSession:
		var m walRemoveInboxSession
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		e.applyRemoveInboxSessionLocked(m.EndUser, m.SessionID)
	default:
		return fmt.Errorf("memstore: unknown WAL op %d", op)
	}
	return nil
}

func (e *Engine) exportSnapshotLocked() (snapshotStateJSON, error) {
	outboxState := e.outboxState
	outboxState.Key = slices.Clone(e.outboxState.Key)
	st := snapshotStateJSON{
		QueueNext:         e.queue.next,
		JanitorQueueNext:  e.janitorQueue.next,
		OutboxRows:        slices.Clone(e.outboxRows),
		OutboxNextOrdinal: e.outboxNextOrdinal,
		OutboxNextWM:      e.outboxNextWM,
		OutboxState:       outboxState,
		OutboxCheckpoints: slices.Clone(e.outboxCheckpoints),
		InputState:        cloneMap(e.inputState),
		InterWatermark:    cloneMap(e.interWatermark),
	}
	if len(e.inputRows) > 0 {
		st.InputRows = make(map[string][]storage.InputAcceptance, len(e.inputRows))
		for sid, rows := range e.inputRows {
			st.InputRows[sid] = slices.Clone(rows)
		}
	}
	if len(e.interRows) > 0 {
		st.InterRows = make(map[string]map[string]storage.InteractionRecord, len(e.interRows))
		for sid, rows := range e.interRows {
			cp := make(map[string]storage.InteractionRecord, len(rows))
			for id, row := range rows {
				row.ResponderScope = slices.Clone(row.ResponderScope)
				cp[id] = row
			}
			st.InterRows[sid] = cp
		}
	}
	if len(e.interRuns) > 0 {
		st.InterRuns = make(map[string]map[string]string, len(e.interRuns))
		for sid, runs := range e.interRuns {
			st.InterRuns[sid] = maps.Clone(runs)
		}
	}
	for sid, s := range e.logs {
		raw := make([][]byte, len(s.events))
		for i, ev := range s.events {
			b, err := v1.MarshalEvent(ev)
			if err != nil {
				return snapshotStateJSON{}, err
			}
			raw[i] = b
		}
		st.Logs = append(st.Logs, snapshotLogJSON{SessionID: sid, BaseSeq: s.baseSeq, Events: raw})
	}
	for sid, segs := range e.archives {
		if len(segs) > 0 {
			st.Archives = append(st.Archives, snapshotArchiveJSON{
				SessionID: sid,
				Segments:  slices.Clone(segs),
			})
		}
	}
	for _, obj := range e.archiveObjects {
		st.ArchiveObjects = append(st.ArchiveObjects, obj)
	}
	for _, eff := range e.effects {
		st.Effects = append(st.Effects, eff)
	}
	for k, recs := range e.effectReceipts {
		st.EffectReceipts = append(st.EffectReceipts, snapshotEffectReceiptsJSON{Key: k, Receipts: cloneMap(recs)})
	}
	for _, p := range e.proposals {
		p.ResultJSON = slices.Clone(p.ResultJSON)
		st.Proposals = append(st.Proposals, p)
	}
	for _, t := range e.tombstones {
		st.Tombstones = append(st.Tombstones, *t)
	}
	for sid := range e.confirmedCreations {
		st.ConfirmedCreations = append(st.ConfirmedCreations, sid)
	}
	for _, r := range e.delRequests {
		st.DelRequests = append(st.DelRequests, *r)
	}
	for _, eu := range e.euTombstones {
		cp := *eu
		cp.Sessions = slices.Clone(eu.Sessions)
		st.EndUsers = append(st.EndUsers, cp)
	}
	for _, s := range e.sessions {
		st.Sessions = append(st.Sessions, *s)
	}
	for _, a := range e.artifacts {
		st.Artifacts = append(st.Artifacts, *a)
	}
	for sid, row := range e.snapshots {
		st.Snapshots = append(st.Snapshots, walPutSnapshot{SessionID: sid, Seq: row.seq, Data: slices.Clone(row.data)})
	}
	for k, n := range e.nodes {
		capsRaw, selRaw, err := encodeNodeProto(*n)
		if err != nil {
			return snapshotStateJSON{}, err
		}
		cp := *n
		cp.Capabilities = nil
		cp.DispatchSelection = nil
		st.Nodes = append(st.Nodes, snapshotNodeJSON{Info: cp, CapabilitiesRaw: capsRaw, DispatchSelectRaw: selRaw, Gen: e.nodeGens[k]})
	}
	for k, b := range e.inbox {
		items := make([]inboxRowJSON, len(b.items))
		for i, r := range b.items {
			items[i] = inboxRowJSON{CallID: r.callID, SessionID: r.sessionID, Payload: slices.Clone(r.payload), Version: r.version}
		}
		st.Inbox = append(st.Inbox, snapshotInboxJSON{EndUser: k.endUser, NodeID: k.nodeID, Version: b.version, Items: items})
	}
	for it := e.queue.head; it != nil; it = it.next {
		st.Queue = append(st.Queue, toSnapshotQueueItem(it))
	}
	for it := e.janitorQueue.head; it != nil; it = it.next {
		st.JanitorQueue = append(st.JanitorQueue, toSnapshotQueueItem(it))
	}
	return st, nil
}

func (e *Engine) importSnapshotLocked(st snapshotStateJSON) error {
	for _, lg := range st.Logs {
		evs := make([]*v1.Event, len(lg.Events))
		for i, b := range lg.Events {
			ev, err := v1.UnmarshalEvent(b)
			if err != nil {
				return err
			}
			evs[i] = ev
		}
		e.logs[lg.SessionID] = &logStream{
			baseSeq: lg.BaseSeq,
			events:  evs,
			txIDs:   make([]uint64, len(evs)),
			changed: make(chan struct{}),
		}
	}
	for _, ar := range st.Archives {
		if len(ar.Segments) > 0 {
			e.archives[ar.SessionID] = slices.Clone(ar.Segments)
		}
	}
	clear(e.archiveObjects)
	clear(e.archiveObjectsBySession)
	for _, obj := range st.ArchiveObjects {
		e.putArchiveObjectLocked(obj)
	}
	for _, eff := range st.Effects {
		e.effects[eff.Key] = eff
	}
	for _, er := range st.EffectReceipts {
		e.effectReceipts[er.Key] = cloneMap(er.Receipts)
	}
	for _, p := range st.Proposals {
		e.proposals[[2]string{p.SessionID, p.ProposalID}] = p
	}
	for _, t := range st.Tombstones {
		cp := t
		e.tombstones[t.SessionID] = &cp
	}
	for _, sid := range st.ConfirmedCreations {
		e.confirmedCreations[sid] = true
	}
	for _, r := range st.DelRequests {
		cp := r
		e.delRequests[r.ID] = &cp
	}
	for _, eu := range st.EndUsers {
		cp := eu
		e.euTombstones[[2]string{eu.BusinessLine, eu.EndUser}] = &cp
	}
	for _, s := range st.Sessions {
		cp := s
		e.sessions[s.ID] = &cp
	}
	for _, a := range st.Artifacts {
		cp := a
		e.artifacts[a.ID] = &cp
	}
	for _, sn := range st.Snapshots {
		e.snapshots[sn.SessionID] = memSnapshotRow{seq: sn.Seq, data: sn.Data}
	}
	for _, n := range st.Nodes {
		cp := n.Info
		if err := decodeNodeProto(&cp, n.CapabilitiesRaw, n.DispatchSelectRaw); err != nil {
			return err
		}
		k := nodeKey{endUser: cp.Scope.EndUser, nodeID: cp.NodeID}
		e.nodes[k] = &cp
		e.nodeGens[k] = n.Gen
	}
	for _, bx := range st.Inbox {
		items := make([]inboxRow, len(bx.Items))
		for i, r := range bx.Items {
			items[i] = inboxRow{callID: r.CallID, sessionID: r.SessionID, payload: r.Payload, version: r.Version}
		}
		e.inbox[nodeKey{endUser: bx.EndUser, nodeID: bx.NodeID}] = &inboxBox{items: items, version: bx.Version}
	}
	e.queue.next = st.QueueNext
	e.queue.clear()
	for _, it := range st.Queue {
		if it.SessionID != "" {
			e.queue.push(fromSnapshotQueueItem(it))
		}
	}
	e.janitorQueue.next = st.JanitorQueueNext
	e.janitorQueue.clear()
	for _, it := range st.JanitorQueue {
		if it.SessionID != "" {
			e.janitorQueue.push(fromSnapshotQueueItem(it))
		}
	}
	if st.InputState != nil {
		e.inputState = st.InputState
	}
	if st.InputRows != nil {
		e.inputRows = st.InputRows
	}
	if st.InterWatermark != nil {
		e.interWatermark = st.InterWatermark
	}
	if st.InterRows != nil {
		e.interRows = st.InterRows
	}
	if st.InterRuns != nil {
		e.interRuns = st.InterRuns
	}
	e.outboxRows = st.OutboxRows
	e.outboxNextOrdinal = st.OutboxNextOrdinal
	e.outboxNextWM = st.OutboxNextWM
	if st.OutboxState.Epoch != "" {
		e.outboxState = st.OutboxState
	}
	e.outboxCheckpoints = st.OutboxCheckpoints
	clear(e.outboxIDs)
	e.outboxBytes = 0
	for i := range e.outboxRows {
		sz := outboxEnvelopeBytes(e.outboxRows[i].OutboxEnvelope)
		e.outboxRows[i].sizeBytes = sz
		e.outboxBytes += sz
		e.outboxIDs[e.outboxRows[i].EnvelopeID] = true
	}
	return nil
}
