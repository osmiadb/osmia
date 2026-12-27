package history

import (
	"bufio"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/watermark"
	"github.com/osmiadb/osmia/internal/opt"
)

// WatchProtocol identifies the client transport used by a Watch or causal
// watermark read.
type WatchProtocol string

const (
	WatchProtocolGRPC     WatchProtocol = EntryGRPC
	WatchProtocolHTTPJSON WatchProtocol = EntryHTTPJSON
)

// WatchFrameState mirrors the wire WatchResponse state enum.
type WatchFrameState string

const (
	WatchFrameWatching  WatchFrameState = "WATCHING"
	WatchFrameHeartbeat WatchFrameState = "HEARTBEAT"
	WatchFrameChanged   WatchFrameState = "CHANGED"
)

// DecodedWatermark holds the decoded binary fields of an opaque watermark token
// without storing any server internal state.
type DecodedWatermark struct {
	DatabaseID         ids.DatabaseID        `json:"database_id"`
	HistoryNumber      ids.HistoryNumber     `json:"history_number,omitzero"`
	HistoryID          string                `json:"history_id,omitempty"`
	PartitionHasTenant bool                  `json:"partition_has_tenant,omitzero"`
	TenantTypeID       ids.TenantTypeID      `json:"tenant_type_id,omitzero"`
	TenantID           string                `json:"tenant_id,omitempty"`
	LSN                logentry.LSN          `json:"lsn"`
	RefLSN             opt.Val[logentry.LSN] `json:"ref_lsn,omitzero"`
	CatalogVersion     ids.CatalogVersion    `json:"catalog_version"`
	ShardMapEpoch      ids.ShardMapEpoch     `json:"shard_map_epoch"`
}

// DecodeWatchWatermark parses raw using internal/format/watermark into a
// DecodedWatermark value for wire history recording and oracle checks.
func DecodeWatchWatermark(raw string) (DecodedWatermark, error) {
	tok, err := watermark.Decode(raw)
	if err != nil {
		return DecodedWatermark{}, err
	}
	dw := DecodedWatermark{
		DatabaseID:     tok.DatabaseHistory.DatabaseID(),
		HistoryNumber:  tok.DatabaseHistory.Number(),
		HistoryID:      tok.DatabaseHistory.HistoryID().String(),
		LSN:            tok.Pos.LSN,
		RefLSN:         tok.Pos.RefLSN,
		CatalogVersion: tok.Pos.CatalogVersion,
		ShardMapEpoch:  tok.Pos.ShardMapEpoch,
	}
	if id, has := tok.Partition.ID(); has {
		dw.PartitionHasTenant = true
		dw.TenantTypeID = tok.Partition.TypeID()
		dw.TenantID = id
	}
	return dw, nil
}

// WatchRecordKind is the sealed payload of one WatchRecord JSONL line.
type WatchRecordKind interface {
	acceptWatch(watchRecordVisitor)
}

// WatchRecordCases handles every WatchRecordKind exhaustively.
//
//exhaustruct:enforce
type WatchRecordCases[R any] struct {
	Invoke  func(WatchInvokeRecord) R
	Frame   func(WatchFrameRecord) R
	End     func(WatchEndRecord) R
	Read    func(WatermarkReadRecord) R
	ReadEnd func(WatermarkReadEndRecord) R
}

type watchRecordVisitor interface {
	invoke(WatchInvokeRecord)
	frame(WatchFrameRecord)
	end(WatchEndRecord)
	read(WatermarkReadRecord)
	readEnd(WatermarkReadEndRecord)
}

type watchRecordMatcher[R any] struct {
	cases WatchRecordCases[R]
	out   R
}

func (m *watchRecordMatcher[R]) invoke(r WatchInvokeRecord)       { m.out = m.cases.Invoke(r) }
func (m *watchRecordMatcher[R]) frame(r WatchFrameRecord)         { m.out = m.cases.Frame(r) }
func (m *watchRecordMatcher[R]) end(r WatchEndRecord)             { m.out = m.cases.End(r) }
func (m *watchRecordMatcher[R]) read(r WatermarkReadRecord)       { m.out = m.cases.Read(r) }
func (m *watchRecordMatcher[R]) readEnd(r WatermarkReadEndRecord) { m.out = m.cases.ReadEnd(r) }

// WatchRecord is one durable JSONL record in a crash-safe Watch wire history.
// PrefixMark increases monotonically so TruncateWatchPrefix mirrors
// recorder.prefix(b) when simulating mid-flight crashes.
type WatchRecord struct {
	Seq        int
	PrefixMark int
	Kind       WatchRecordKind
}

// Match dispatches r.Kind exhaustively through c.
func (r WatchRecord) Match[R any](c WatchRecordCases[R]) R {
	m := &watchRecordMatcher[R]{cases: c}
	r.Kind.acceptWatch(m)
	return m.out
}

// WatchInvokeRecord is recorded durably before sending a Watch RPC. Raw bearer
// secrets and raw fence token strings are never stored.
type WatchInvokeRecord struct {
	WatchID           int                       `json:"watch_id"`
	Worker            int                       `json:"worker"`
	Protocol          WatchProtocol             `json:"protocol"`
	Tenant            opt.Val[TenantRef]        `json:"tenant,omitzero"`
	TokenName         opt.Val[string]           `json:"token_name,omitzero"`
	JWT               JWTCredential             `json:"jwt,omitzero"`
	FenceTokenRef     opt.Val[string]           `json:"fence_token_ref,omitzero"`
	SQL               string                    `json:"sql"`
	Params            []Value                   `json:"params,omitempty"`
	Tag               opt.Val[string]           `json:"tag,omitzero"`
	PageSize          opt.Val[uint32]           `json:"page_size,omitzero"`
	PageToken         opt.Val[string]           `json:"page_token,omitzero"`
	AfterWatermarkRaw opt.Val[string]           `json:"after_watermark_raw,omitzero"`
	AfterWatermark    opt.Val[DecodedWatermark] `json:"after_watermark,omitzero"`
	SentAt            opt.Val[time.Time]        `json:"sent_at,omitzero"`
}

func (k WatchInvokeRecord) acceptWatch(v watchRecordVisitor) { v.invoke(k) }

// WatchFrameRecord records one WATCHING, HEARTBEAT, or CHANGED frame observed
// on an active Watch stream.
type WatchFrameRecord struct {
	WatchID      int                       `json:"watch_id"`
	Worker       int                       `json:"worker"`
	FrameSeq     int                       `json:"frame_seq"`
	State        WatchFrameState           `json:"state"`
	WatermarkRaw opt.Val[string]           `json:"watermark_raw,omitzero"`
	Watermark    opt.Val[DecodedWatermark] `json:"watermark,omitzero"`
	ObservedAt   opt.Val[time.Time]        `json:"observed_at,omitzero"`
}

func (k WatchFrameRecord) acceptWatch(v watchRecordVisitor) { v.frame(k) }

// WatchEndRecord records the terminal outcome of a Watch stream.
type WatchEndRecord struct {
	WatchID         int                `json:"watch_id"`
	Worker          int                `json:"worker"`
	Outcome         Outcome            `json:"outcome"`
	Code            opt.Val[string]    `json:"code,omitzero"`
	Reason          opt.Val[string]    `json:"reason,omitzero"`
	Metadata        map[string]string  `json:"metadata,omitempty"`
	Error           opt.Val[string]    `json:"error,omitzero"`
	ClientCancelled bool               `json:"client_cancelled,omitzero"`
	EndedAt         opt.Val[time.Time] `json:"ended_at,omitzero"`
}

func (k WatchEndRecord) acceptWatch(v watchRecordVisitor) { v.end(k) }

// WatermarkReadRecord is recorded durably before sending a causal
// min_watermark follow-up Query, ExecuteTx, or BeginTx RPC.
type WatermarkReadRecord struct {
	ReadID          int                       `json:"read_id"`
	Worker          int                       `json:"worker"`
	Method          string                    `json:"method"`
	Protocol        WatchProtocol             `json:"protocol"`
	SourceWatchID   opt.Val[int]              `json:"source_watch_id,omitzero"`
	Tenant          opt.Val[TenantRef]        `json:"tenant,omitzero"`
	TokenName       opt.Val[string]           `json:"token_name,omitzero"`
	JWT             JWTCredential             `json:"jwt,omitzero"`
	FenceTokenRef   opt.Val[string]           `json:"fence_token_ref,omitzero"`
	SQL             string                    `json:"sql"`
	Params          []Value                   `json:"params,omitempty"`
	PageSize        opt.Val[uint32]           `json:"page_size,omitzero"`
	PageToken       opt.Val[string]           `json:"page_token,omitzero"`
	MinWatermarkRaw string                    `json:"min_watermark_raw"`
	MinWatermark    opt.Val[DecodedWatermark] `json:"min_watermark,omitzero"`
	SentAt          opt.Val[time.Time]        `json:"sent_at,omitzero"`
}

func (k WatermarkReadRecord) acceptWatch(v watchRecordVisitor) { v.read(k) }

// WatermarkReadEndRecord records the wire outcome and rows returned by a causal
// min_watermark follow-up read.
type WatermarkReadEndRecord struct {
	ReadID   int                `json:"read_id"`
	Worker   int                `json:"worker"`
	Outcome  Outcome            `json:"outcome"`
	Columns  []string           `json:"columns,omitempty"`
	Rows     [][]Value          `json:"rows,omitempty"`
	Code     opt.Val[string]    `json:"code,omitzero"`
	Reason   opt.Val[string]    `json:"reason,omitzero"`
	Metadata map[string]string  `json:"metadata,omitempty"`
	Error    opt.Val[string]    `json:"error,omitzero"`
	EndedAt  opt.Val[time.Time] `json:"ended_at,omitzero"`
}

func (k WatermarkReadEndRecord) acceptWatch(v watchRecordVisitor) { v.readEnd(k) }

// TruncateWatchPrefix returns a copy of recs keeping only records whose
// PrefixMark is at most maxMark, mirroring crash-boundary truncation.
func TruncateWatchPrefix(recs []WatchRecord, maxMark int) []WatchRecord {
	n := 0
	for n < len(recs) && recs[n].PrefixMark <= maxMark {
		n++
	}
	return slices.Clone(recs[:n])
}

const (
	watchKindInvoke  = "watch_invoke"
	watchKindFrame   = "watch_frame"
	watchKindEnd     = "watch_end"
	watchKindRead    = "watermark_read"
	watchKindReadEnd = "watermark_read_end"
)

type watchHeaderWire struct {
	Seq        int    `json:"seq"`
	PrefixMark int    `json:"prefix_mark"`
	Kind       string `json:"kind"`
}

type watchInvokeWire struct {
	watchHeaderWire
	WatchInvokeRecord
}

type watchFrameWire struct {
	watchHeaderWire
	WatchFrameRecord
}

type watchEndWire struct {
	watchHeaderWire
	WatchEndRecord
}

type watermarkReadWire struct {
	watchHeaderWire
	WatermarkReadRecord
}

type watermarkReadEndWire struct {
	watchHeaderWire
	WatermarkReadEndRecord
}

// MarshalJSON encodes r as one tagged JSON object.
func (r WatchRecord) MarshalJSON() ([]byte, error) {
	if r.Kind == nil {
		return nil, errors.New("watch record has no kind")
	}
	return r.Match(WatchRecordCases[func() ([]byte, error)]{
		Invoke: func(k WatchInvokeRecord) func() ([]byte, error) {
			return func() ([]byte, error) {
				if err := validateWatchProtocol(k.Protocol); err != nil {
					return nil, err
				}
				return json.Marshal(watchInvokeWire{
					watchHeaderWire:   watchHeaderWire{Seq: r.Seq, PrefixMark: r.PrefixMark, Kind: watchKindInvoke},
					WatchInvokeRecord: k,
				}, json.Deterministic(true))
			}
		},
		Frame: func(k WatchFrameRecord) func() ([]byte, error) {
			return func() ([]byte, error) {
				if err := validateWatchFrameState(k.State); err != nil {
					return nil, err
				}
				return json.Marshal(watchFrameWire{
					watchHeaderWire:  watchHeaderWire{Seq: r.Seq, PrefixMark: r.PrefixMark, Kind: watchKindFrame},
					WatchFrameRecord: k,
				}, json.Deterministic(true))
			}
		},
		End: func(k WatchEndRecord) func() ([]byte, error) {
			return func() ([]byte, error) {
				if !validOutcome(k.Outcome) {
					return nil, fmt.Errorf("watch end record has invalid outcome %q", k.Outcome)
				}
				return json.Marshal(watchEndWire{
					watchHeaderWire: watchHeaderWire{Seq: r.Seq, PrefixMark: r.PrefixMark, Kind: watchKindEnd},
					WatchEndRecord:  k,
				}, json.Deterministic(true))
			}
		},
		Read: func(k WatermarkReadRecord) func() ([]byte, error) {
			return func() ([]byte, error) {
				if err := validateWatchProtocol(k.Protocol); err != nil {
					return nil, err
				}
				if err := validateWatermarkReadMethod(k.Method); err != nil {
					return nil, err
				}
				return json.Marshal(watermarkReadWire{
					watchHeaderWire:     watchHeaderWire{Seq: r.Seq, PrefixMark: r.PrefixMark, Kind: watchKindRead},
					WatermarkReadRecord: k,
				}, json.Deterministic(true))
			}
		},
		ReadEnd: func(k WatermarkReadEndRecord) func() ([]byte, error) {
			return func() ([]byte, error) {
				if !validOutcome(k.Outcome) {
					return nil, fmt.Errorf("watermark read end record has invalid outcome %q", k.Outcome)
				}
				return json.Marshal(watermarkReadEndWire{
					watchHeaderWire:        watchHeaderWire{Seq: r.Seq, PrefixMark: r.PrefixMark, Kind: watchKindReadEnd},
					WatermarkReadEndRecord: k,
				}, json.Deterministic(true))
			}
		},
	})()
}

// UnmarshalJSON decodes a WatchRecord written by MarshalJSON, rejecting unknown
// fields and mismatched variant tags.
func (r *WatchRecord) UnmarshalJSON(data []byte) error {
	var head struct {
		Kind string `json:"kind"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return err
	}
	switch head.Kind {
	case watchKindInvoke:
		var w watchInvokeWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		if err := validateWatchProtocol(w.Protocol); err != nil {
			return err
		}
		*r = WatchRecord{Seq: w.Seq, PrefixMark: w.PrefixMark, Kind: w.WatchInvokeRecord}
		return nil
	case watchKindFrame:
		var w watchFrameWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		if err := validateWatchFrameState(w.State); err != nil {
			return err
		}
		*r = WatchRecord{Seq: w.Seq, PrefixMark: w.PrefixMark, Kind: w.WatchFrameRecord}
		return nil
	case watchKindEnd:
		var w watchEndWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		if !validOutcome(w.Outcome) {
			return fmt.Errorf("watch end record has invalid outcome %q", w.Outcome)
		}
		*r = WatchRecord{Seq: w.Seq, PrefixMark: w.PrefixMark, Kind: w.WatchEndRecord}
		return nil
	case watchKindRead:
		var w watermarkReadWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		if err := validateWatchProtocol(w.Protocol); err != nil {
			return err
		}
		if err := validateWatermarkReadMethod(w.Method); err != nil {
			return err
		}
		*r = WatchRecord{Seq: w.Seq, PrefixMark: w.PrefixMark, Kind: w.WatermarkReadRecord}
		return nil
	case watchKindReadEnd:
		var w watermarkReadEndWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		if !validOutcome(w.Outcome) {
			return fmt.Errorf("watermark read end record has invalid outcome %q", w.Outcome)
		}
		*r = WatchRecord{Seq: w.Seq, PrefixMark: w.PrefixMark, Kind: w.WatermarkReadEndRecord}
		return nil
	default:
		return fmt.Errorf("watch record has unknown kind %q", head.Kind)
	}
}

func validateWatchProtocol(p WatchProtocol) error {
	switch p {
	case WatchProtocolGRPC, WatchProtocolHTTPJSON:
		return nil
	default:
		return fmt.Errorf("watch record has invalid protocol %q", p)
	}
}

func validateWatchFrameState(s WatchFrameState) error {
	switch s {
	case WatchFrameWatching, WatchFrameHeartbeat, WatchFrameChanged:
		return nil
	default:
		return fmt.Errorf("watch frame has invalid state %q", s)
	}
}

func validateWatermarkReadMethod(m string) error {
	switch m {
	case MethodQuery, MethodExecuteTx, MethodTransaction:
		return nil
	default:
		return fmt.Errorf("watermark read has invalid method %q", m)
	}
}

// WriteWatchHistory writes recs to w as deterministic JSONL.
func WriteWatchHistory(w io.Writer, recs []WatchRecord) error {
	bw := bufio.NewWriter(w)
	for _, rec := range recs {
		b, err := json.Marshal(rec, json.Deterministic(true))
		if err != nil {
			return fmt.Errorf("encode watch record %d: %w", rec.Seq, err)
		}
		if _, err := bw.Write(append(b, '\n')); err != nil {
			return fmt.Errorf("write watch record %d: %w", rec.Seq, err)
		}
	}
	return bw.Flush()
}

// ReadWatchHistory reads JSONL records written by WriteWatchHistory.
func ReadWatchHistory(r io.Reader) ([]WatchRecord, error) {
	var out []WatchRecord
	s := bufio.NewScanner(r)
	s.Buffer(nil, 64<<20)
	for n := 1; s.Scan(); n++ {
		var rec WatchRecord
		if err := json.Unmarshal(s.Bytes(), &rec, json.RejectUnknownMembers(true)); err != nil {
			return nil, fmt.Errorf("line %d of the watch history is not a watch record: %w", n, err)
		}
		out = append(out, rec)
	}
	if err := s.Err(); err != nil {
		return nil, fmt.Errorf("read watch history: %w", err)
	}
	return out, nil
}
