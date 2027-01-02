package history

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// BackupPreSendActionKind is the sealed set of pre-send action shapes
// recorded before a client request is transmitted in a backup sidecar.
type BackupPreSendActionKind interface {
	backupPreSendActionKind()
}

// BackupPreSendActionCases holds one handler per BackupPreSendActionKind variant.
//
//exhaustruct:enforce
type BackupPreSendActionCases[R any] struct {
	TableWrite      func(BackupTableWrite) R
	StreamEmit      func(BackupStreamEmit) R
	EventEmit       func(BackupEventEmit) R
	SharedReadWrite func(BackupSharedReadWrite) R
	OutboxEmit      func(BackupOutboxEmit) R
	ScheduleTrigger func(BackupScheduleTrigger) R
}

const (
	preSendKindTableWrite      = "table_write"
	preSendKindStreamEmit      = "stream_emit"
	preSendKindEventEmit       = "event_emit"
	preSendKindSharedReadWrite = "shared_read_write"
	preSendKindOutboxEmit      = "outbox_emit"
	preSendKindScheduleTrigger = "schedule_trigger"
)

// BackupTableWrite records a pre-send table insert or upsert. Tenant is None
// for a SHARED table.
type BackupTableWrite struct {
	Tenant opt.Val[string] `json:"tenant,omitzero"`
	Table  string          `json:"table"`
	Key    int64           `json:"key"`
	Value  string          `json:"value"`
}

// BackupStreamEmit records a pre-send direct stream emit.
type BackupStreamEmit struct {
	Tenant  string `json:"tenant"`
	Stream  string `json:"stream"`
	Payload string `json:"payload"`
}

// BackupEventEmit records a pre-send direct EVENT emit.
type BackupEventEmit struct {
	Tenant  string `json:"tenant"`
	Event   string `json:"event"`
	Payload string `json:"payload"`
}

// BackupSharedReadWrite records a pre-send tenant write derived from reading a
// Global SHARED row.
type BackupSharedReadWrite struct {
	Tenant   string `json:"tenant"`
	Table    string `json:"table"`
	Key      int64  `json:"key"`
	Value    string `json:"value"`
	RefTable string `json:"ref_table"`
	RefKey   int64  `json:"ref_key"`
}

// BackupOutboxEmit records a pre-send asynchronous cross-shard outbox emit.
type BackupOutboxEmit struct {
	Tenant    string `json:"tenant"`
	DstTenant string `json:"dst_tenant"`
	Stream    string `json:"stream"`
	Payload   string `json:"payload"`
}

// BackupScheduleTrigger records a pre-send manual TRIGGER SCHEDULE request.
type BackupScheduleTrigger struct {
	Schedule string `json:"schedule"`
}

func (BackupTableWrite) backupPreSendActionKind()      {}
func (BackupStreamEmit) backupPreSendActionKind()      {}
func (BackupEventEmit) backupPreSendActionKind()       {}
func (BackupSharedReadWrite) backupPreSendActionKind() {}
func (BackupOutboxEmit) backupPreSendActionKind()      {}
func (BackupScheduleTrigger) backupPreSendActionKind() {}

// BackupPreSendAction wraps one sealed pre-send action shape.
type BackupPreSendAction struct {
	Kind BackupPreSendActionKind
}

// Match runs the case in c matching a.Kind.
func (a BackupPreSendAction) Match[R any](c BackupPreSendActionCases[R]) R {
	switch k := a.Kind.(type) {
	case BackupTableWrite:
		return c.TableWrite(k)
	case BackupStreamEmit:
		return c.StreamEmit(k)
	case BackupEventEmit:
		return c.EventEmit(k)
	case BackupSharedReadWrite:
		return c.SharedReadWrite(k)
	case BackupOutboxEmit:
		return c.OutboxEmit(k)
	case BackupScheduleTrigger:
		return c.ScheduleTrigger(k)
	default:
		panic(fmt.Sprintf("history: unexpected BackupPreSendActionKind %T", a.Kind))
	}
}

// KindName returns the wire tag identifying a.Kind.
func (a BackupPreSendAction) KindName() string {
	if a.Kind == nil {
		return ""
	}
	return a.Match(BackupPreSendActionCases[string]{
		TableWrite:      func(BackupTableWrite) string { return preSendKindTableWrite },
		StreamEmit:      func(BackupStreamEmit) string { return preSendKindStreamEmit },
		EventEmit:       func(BackupEventEmit) string { return preSendKindEventEmit },
		SharedReadWrite: func(BackupSharedReadWrite) string { return preSendKindSharedReadWrite },
		OutboxEmit:      func(BackupOutboxEmit) string { return preSendKindOutboxEmit },
		ScheduleTrigger: func(BackupScheduleTrigger) string { return preSendKindScheduleTrigger },
	})
}

// Validate checks that a holds a valid variant with required names present.
func (a BackupPreSendAction) Validate() error {
	if a.Kind == nil {
		return errors.New("backup pre-send action has no kind")
	}
	return a.Match(BackupPreSendActionCases[error]{
		TableWrite: func(w BackupTableWrite) error {
			if w.Table == "" {
				return errors.New("table_write pre-send action has empty table")
			}
			if tenant, ok := w.Tenant.Get(); ok && tenant == "" {
				return errors.New("table_write pre-send action has empty tenant")
			}
			return nil
		},
		StreamEmit: func(e BackupStreamEmit) error {
			if e.Tenant == "" || e.Stream == "" {
				return errors.New("stream_emit pre-send action requires tenant and stream")
			}
			return nil
		},
		EventEmit: func(e BackupEventEmit) error {
			if e.Tenant == "" || e.Event == "" {
				return errors.New("event_emit pre-send action requires tenant and event")
			}
			return nil
		},
		SharedReadWrite: func(rw BackupSharedReadWrite) error {
			if rw.Tenant == "" || rw.Table == "" || rw.RefTable == "" {
				return errors.New("shared_read_write pre-send action requires tenant, table, and ref_table")
			}
			return nil
		},
		OutboxEmit: func(ob BackupOutboxEmit) error {
			if ob.Tenant == "" || ob.DstTenant == "" || ob.Stream == "" {
				return errors.New("outbox_emit pre-send action requires tenant, dst_tenant, and stream")
			}
			return nil
		},
		ScheduleTrigger: func(tr BackupScheduleTrigger) error {
			if tr.Schedule == "" {
				return errors.New("schedule_trigger pre-send action has empty schedule")
			}
			return nil
		},
	})
}

type tableWriteWire struct {
	Kind string `json:"kind"`
	BackupTableWrite
}

type streamEmitWire struct {
	Kind string `json:"kind"`
	BackupStreamEmit
}

type eventEmitWire struct {
	Kind string `json:"kind"`
	BackupEventEmit
}

type sharedReadWriteWire struct {
	Kind string `json:"kind"`
	BackupSharedReadWrite
}

type outboxEmitWire struct {
	Kind string `json:"kind"`
	BackupOutboxEmit
}

type scheduleTriggerWire struct {
	Kind string `json:"kind"`
	BackupScheduleTrigger
}

// MarshalJSON encodes a as a tagged JSON object.
func (a BackupPreSendAction) MarshalJSON() ([]byte, error) {
	if err := a.Validate(); err != nil {
		return nil, err
	}
	return a.Match(BackupPreSendActionCases[func() ([]byte, error)]{
		TableWrite: func(w BackupTableWrite) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(tableWriteWire{Kind: preSendKindTableWrite, BackupTableWrite: w}, json.Deterministic(true))
			}
		},
		StreamEmit: func(e BackupStreamEmit) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(streamEmitWire{Kind: preSendKindStreamEmit, BackupStreamEmit: e}, json.Deterministic(true))
			}
		},
		EventEmit: func(e BackupEventEmit) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(eventEmitWire{Kind: preSendKindEventEmit, BackupEventEmit: e}, json.Deterministic(true))
			}
		},
		SharedReadWrite: func(rw BackupSharedReadWrite) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(sharedReadWriteWire{Kind: preSendKindSharedReadWrite, BackupSharedReadWrite: rw}, json.Deterministic(true))
			}
		},
		OutboxEmit: func(ob BackupOutboxEmit) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(outboxEmitWire{Kind: preSendKindOutboxEmit, BackupOutboxEmit: ob}, json.Deterministic(true))
			}
		},
		ScheduleTrigger: func(tr BackupScheduleTrigger) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(scheduleTriggerWire{Kind: preSendKindScheduleTrigger, BackupScheduleTrigger: tr}, json.Deterministic(true))
			}
		},
	})()
}

// UnmarshalJSON decodes a tagged JSON pre-send action, rejecting unknown
// members, cross-variant fields, and invalid required fields.
func (a *BackupPreSendAction) UnmarshalJSON(data []byte) error {
	var head struct {
		Kind string `json:"kind"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return err
	}
	switch head.Kind {
	case preSendKindTableWrite:
		var w tableWriteWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		a.Kind = w.BackupTableWrite
	case preSendKindStreamEmit:
		var w streamEmitWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		a.Kind = w.BackupStreamEmit
	case preSendKindEventEmit:
		var w eventEmitWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		a.Kind = w.BackupEventEmit
	case preSendKindSharedReadWrite:
		var w sharedReadWriteWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		a.Kind = w.BackupSharedReadWrite
	case preSendKindOutboxEmit:
		var w outboxEmitWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		a.Kind = w.BackupOutboxEmit
	case preSendKindScheduleTrigger:
		var w scheduleTriggerWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		a.Kind = w.BackupScheduleTrigger
	default:
		return fmt.Errorf("backup pre-send action has kind %q", head.Kind)
	}
	return a.Validate()
}

// BackupPreSendRecord holds all commit-verification inputs captured before a
// client request is transmitted, so oracle replay never depends on EndRequest.
type BackupPreSendRecord struct {
	Index      int                 `json:"index"`
	Life       int                 `json:"life"`
	Op         int                 `json:"op"`
	EventIndex int                 `json:"event_index"`
	Action     BackupPreSendAction `json:"action"`
	SentAt     time.Time           `json:"sent_at,omitzero"`
	Marker     opt.Val[int64]      `json:"marker,omitzero"`
}

// RestoreModeKind is the sealed set of pre-start restore fixup modes.
//
//sumtype:decl
type RestoreModeKind interface {
	restoreModeKind()
}

// RestoreModeCases holds one handler per RestoreModeKind variant.
//
//exhaustruct:enforce
type RestoreModeCases[R any] struct {
	Restore func(RestoreModeRestore) R
	Clone   func(RestoreModeClone) R
}

const (
	restoreModeKindRestore = "restore"
	restoreModeKindClone   = "clone"
)

// RestoreModeRestore rewrites Meta's database_id and sets background_paused.
// PausedAt is present for published restores and absent for refused restores.
//
//exhaustruct:enforce
type RestoreModeRestore struct {
	PausedAt opt.Val[ids.EpochMicros] `json:"paused_at,omitzero"`
}

// RestoreModeClone rewrites Meta's database_id, sets background_paused, and
// clears auth keys across all shards. PausedAt is present for published
// restores and absent for refused restores.
//
//exhaustruct:enforce
type RestoreModeClone struct {
	PausedAt opt.Val[ids.EpochMicros] `json:"paused_at,omitzero"`
}

func (RestoreModeRestore) restoreModeKind() {}
func (RestoreModeClone) restoreModeKind()   {}

// RestoreMode wraps one sealed restore fixup mode.
type RestoreMode struct {
	Kind RestoreModeKind
}

// Match runs the case in c matching m.Kind.
func (m RestoreMode) Match[R any](c RestoreModeCases[R]) R {
	switch k := m.Kind.(type) {
	case RestoreModeRestore:
		return c.Restore(k)
	case RestoreModeClone:
		return c.Clone(k)
	default:
		panic(fmt.Sprintf("history: unexpected RestoreModeKind %T", m.Kind))
	}
}

// Validate checks that m holds a concrete RestoreModeKind value.
func (m RestoreMode) Validate() error {
	switch m.Kind.(type) {
	case RestoreModeRestore, RestoreModeClone:
		return nil
	default:
		return fmt.Errorf("restore observation mode has invalid kind %T", m.Kind)
	}
}

type restoreModePausedWire struct {
	Kind     string                   `json:"kind"`
	PausedAt opt.Val[ids.EpochMicros] `json:"paused_at,omitzero"`
}

// MarshalJSON encodes m as a tagged JSON object.
func (m RestoreMode) MarshalJSON() ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return m.Match(RestoreModeCases[func() ([]byte, error)]{
		Restore: func(r RestoreModeRestore) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(restoreModePausedWire{Kind: restoreModeKindRestore, PausedAt: r.PausedAt}, json.Deterministic(true))
			}
		},
		Clone: func(c RestoreModeClone) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(restoreModePausedWire{Kind: restoreModeKindClone, PausedAt: c.PausedAt}, json.Deterministic(true))
			}
		},
	})()
}

// UnmarshalJSON decodes a tagged JSON restore mode, rejecting unknown or
// cross-variant fields.
func (m *RestoreMode) UnmarshalJSON(data []byte) error {
	var head struct {
		Kind string `json:"kind"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return err
	}
	switch head.Kind {
	case restoreModeKindRestore:
		var w restoreModePausedWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		m.Kind = RestoreModeRestore{PausedAt: w.PausedAt}
		return nil
	case restoreModeKindClone:
		var w restoreModePausedWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		m.Kind = RestoreModeClone{PausedAt: w.PausedAt}
		return nil
	default:
		return fmt.Errorf("restore observation mode has kind %q", head.Kind)
	}
}

// RestoreOutcomeKind is the sealed set of outcomes for one offline restore
// attempt.
type RestoreOutcomeKind interface {
	restoreOutcomeKind()
}

// RestoreOutcomeCases holds one handler per RestoreOutcomeKind variant.
//
//exhaustruct:enforce
type RestoreOutcomeCases[R any] struct {
	Published      func(RestorePublished) R
	RefusedGap     func(RestoreRefusedGap) R
	RefusedArchive func(RestoreRefusedArchive) R
}

const (
	restoreOutcomePublished      = "published"
	restoreOutcomeRefusedGap     = "refused_gap"
	restoreOutcomeRefusedArchive = "refused_archive"
)

// RestorePublished records a restore that published a runnable data directory.
type RestorePublished struct {
	NewDBID     ids.DatabaseID `json:"new_db_id"`
	RestoredDir string         `json:"restored_dir"`
}

// RestoreRefusedGap records a restore refused due to a missing LSN range.
type RestoreRefusedGap struct {
	Error string       `json:"error"`
	Shard ids.ShardID  `json:"shard"`
	First logentry.LSN `json:"first"`
	Last  logentry.LSN `json:"last"`
}

// RestoreRefusedArchive records a restore refused due to archive corruption or
// missing archive metadata.
type RestoreRefusedArchive struct {
	Error string `json:"error"`
}

func (RestorePublished) restoreOutcomeKind()      {}
func (RestoreRefusedGap) restoreOutcomeKind()     {}
func (RestoreRefusedArchive) restoreOutcomeKind() {}

// RestoreOutcome wraps one sealed restore outcome.
type RestoreOutcome struct {
	Kind RestoreOutcomeKind
}

// Match runs the case in c matching o.Kind.
func (o RestoreOutcome) Match[R any](c RestoreOutcomeCases[R]) R {
	switch k := o.Kind.(type) {
	case RestorePublished:
		return c.Published(k)
	case RestoreRefusedGap:
		return c.RefusedGap(k)
	case RestoreRefusedArchive:
		return c.RefusedArchive(k)
	default:
		panic(fmt.Sprintf("history: unexpected RestoreOutcomeKind %T", o.Kind))
	}
}

// Validate checks that o holds a valid outcome variant with required fields.
func (o RestoreOutcome) Validate() error {
	if o.Kind == nil {
		return errors.New("restore observation outcome has no kind")
	}
	return o.Match(RestoreOutcomeCases[error]{
		Published: func(p RestorePublished) error {
			if p.NewDBID == (ids.DatabaseID{}) {
				return errors.New("published restore outcome requires non-zero new_db_id")
			}
			if p.RestoredDir == "" {
				return errors.New("published restore outcome requires restored_dir")
			}
			return nil
		},
		RefusedGap: func(g RestoreRefusedGap) error {
			if g.Error == "" || g.Shard == "" || g.First == 0 || g.Last < g.First {
				return errors.New("refused_gap restore outcome requires error, shard, first > 0, and first <= last")
			}
			return nil
		},
		RefusedArchive: func(a RestoreRefusedArchive) error {
			if a.Error == "" {
				return errors.New("refused_archive restore outcome requires error")
			}
			return nil
		},
	})
}

type restorePublishedWire struct {
	Kind string `json:"kind"`
	RestorePublished
}

type restoreRefusedGapWire struct {
	Kind string `json:"kind"`
	RestoreRefusedGap
}

type restoreRefusedArchiveWire struct {
	Kind string `json:"kind"`
	RestoreRefusedArchive
}

// MarshalJSON encodes o as a tagged JSON object.
func (o RestoreOutcome) MarshalJSON() ([]byte, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return o.Match(RestoreOutcomeCases[func() ([]byte, error)]{
		Published: func(p RestorePublished) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(restorePublishedWire{Kind: restoreOutcomePublished, RestorePublished: p}, json.Deterministic(true))
			}
		},
		RefusedGap: func(g RestoreRefusedGap) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(restoreRefusedGapWire{Kind: restoreOutcomeRefusedGap, RestoreRefusedGap: g}, json.Deterministic(true))
			}
		},
		RefusedArchive: func(a RestoreRefusedArchive) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(restoreRefusedArchiveWire{Kind: restoreOutcomeRefusedArchive, RestoreRefusedArchive: a}, json.Deterministic(true))
			}
		},
	})()
}

// UnmarshalJSON decodes a tagged JSON restore outcome, rejecting unknown or
// cross-variant fields and invalid required fields.
func (o *RestoreOutcome) UnmarshalJSON(data []byte) error {
	var head struct {
		Kind string `json:"kind"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return err
	}
	switch head.Kind {
	case restoreOutcomePublished:
		var w restorePublishedWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		o.Kind = w.RestorePublished
	case restoreOutcomeRefusedGap:
		var w restoreRefusedGapWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		o.Kind = w.RestoreRefusedGap
	case restoreOutcomeRefusedArchive:
		var w restoreRefusedArchiveWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		o.Kind = w.RestoreRefusedArchive
	default:
		return fmt.Errorf("restore observation outcome has kind %q", head.Kind)
	}
	return o.Validate()
}

// BackupObservationKind tags each sealed BackupObservation variant in JSON.
type BackupObservationKind interface {
	backupObservationKind()
}

// BackupObservationCases holds one handler per BackupObservationKind variant.
//
//exhaustruct:enforce
type BackupObservationCases[R any] struct {
	Archive func(ArchiveObservation) R
	Restore func(RestoreObservation) R
	Quiesce func(QuiesceObservation) R
}

const (
	obsKindArchive = "archive"
	obsKindRestore = "restore"
	obsKindQuiesce = "quiesce"
)

// ArchiveObservation records one point-in-time snapshot of backup destination
// objects, base checkpoint LSNs, and shipped watermarks.
type ArchiveObservation struct {
	Life          int                                 `json:"life"`
	At            int                                 `json:"at"`
	Bucket        string                              `json:"bucket,omitempty"`
	Prefix        string                              `json:"prefix,omitempty"`
	ObjectCount   int                                 `json:"object_count"`
	WatermarkLSNs map[ids.ShardID]logentry.LSN        `json:"watermark_lsns,omitempty"`
	HighTimes     map[ids.ShardID]backupfmt.UnixNanos `json:"high_times,omitempty"`
	BaseLSNs      map[ids.ShardID][]logentry.LSN      `json:"base_lsns,omitempty"`
}

func (ArchiveObservation) backupObservationKind() {}

// RestoreObservation records one offline restore attempt with its sealed mode
// and sealed outcome.
type RestoreObservation struct {
	Life    int                          `json:"life"`
	At      int                          `json:"at"`
	Target  opt.Val[backupfmt.UnixNanos] `json:"target,omitzero"`
	Mode    RestoreMode                  `json:"mode"`
	Outcome RestoreOutcome               `json:"outcome"`
}

func (RestoreObservation) backupObservationKind() {}

// Validate checks that r has non-negative positions, valid sealed Mode and
// Outcome fields, and paused_at presence consistent with the restore outcome.
func (r RestoreObservation) Validate() error {
	if r.Life < 0 || r.At < 0 {
		return fmt.Errorf("restore observation has negative position (life=%d, at=%d)", r.Life, r.At)
	}
	if err := r.Mode.Validate(); err != nil {
		return err
	}
	if err := r.Outcome.Validate(); err != nil {
		return err
	}
	pausedAt := r.Mode.Match(RestoreModeCases[opt.Val[ids.EpochMicros]]{
		Restore: func(m RestoreModeRestore) opt.Val[ids.EpochMicros] { return m.PausedAt },
		Clone:   func(c RestoreModeClone) opt.Val[ids.EpochMicros] { return c.PausedAt },
	})
	return r.Outcome.Match(RestoreOutcomeCases[error]{
		Published: func(RestorePublished) error {
			if !pausedAt.IsSome() {
				return errors.New("published restore or clone requires paused_at")
			}
			return nil
		},
		RefusedGap: func(RestoreRefusedGap) error {
			if pausedAt.IsSome() {
				return errors.New("refused_gap restore must not set paused_at")
			}
			return nil
		},
		RefusedArchive: func(RestoreRefusedArchive) error {
			if pausedAt.IsSome() {
				return errors.New("refused_archive restore must not set paused_at")
			}
			return nil
		},
	})
}

// QuiesceObservation records one background-pause interval observed during a
// life, distinguishing --quiesce startup persistence from client RPCs.
type QuiesceObservation struct {
	Life     int                      `json:"life"`
	StartAt  int                      `json:"start_at"`
	EndAt    opt.Val[int]             `json:"end_at,omitzero"`
	ViaCLI   bool                     `json:"via_cli,omitzero"`
	PausedAt opt.Val[ids.EpochMicros] `json:"paused_at,omitzero"`
}

func (QuiesceObservation) backupObservationKind() {}

// BackupObservation wraps one sealed archive, restore, or quiesce observation.
type BackupObservation struct {
	Kind BackupObservationKind
}

// Match runs the case in c matching o.Kind.
func (o BackupObservation) Match[R any](c BackupObservationCases[R]) R {
	switch k := o.Kind.(type) {
	case ArchiveObservation:
		return c.Archive(k)
	case RestoreObservation:
		return c.Restore(k)
	case QuiesceObservation:
		return c.Quiesce(k)
	default:
		panic(fmt.Sprintf("history: unexpected BackupObservationKind %T", o.Kind))
	}
}

// Validate checks that o holds a valid observation variant.
func (o BackupObservation) Validate() error {
	if o.Kind == nil {
		return errors.New("backup observation has no kind")
	}
	return o.Match(BackupObservationCases[error]{
		Archive: func(a ArchiveObservation) error {
			if a.Life < 0 || a.At < 0 || a.ObjectCount < 0 {
				return fmt.Errorf("archive observation has negative field (life=%d, at=%d, object_count=%d)", a.Life, a.At, a.ObjectCount)
			}
			return nil
		},
		Restore: func(r RestoreObservation) error { return r.Validate() },
		Quiesce: func(q QuiesceObservation) error {
			if q.Life < 0 || q.StartAt < 0 {
				return fmt.Errorf("quiesce observation has negative position (life=%d, start_at=%d)", q.Life, q.StartAt)
			}
			if end, ok := q.EndAt.Get(); ok && end < q.StartAt {
				return fmt.Errorf("quiesce observation end_at %d precedes start_at %d", end, q.StartAt)
			}
			return nil
		},
	})
}

type archiveObsWire struct {
	Kind string `json:"kind"`
	ArchiveObservation
}

type restoreObsWire struct {
	Kind string `json:"kind"`
	RestoreObservation
}

type quiesceObsWire struct {
	Kind string `json:"kind"`
	QuiesceObservation
}

// MarshalJSON encodes o as a tagged JSON object.
func (o BackupObservation) MarshalJSON() ([]byte, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return o.Match(BackupObservationCases[func() ([]byte, error)]{
		Archive: func(a ArchiveObservation) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(archiveObsWire{Kind: obsKindArchive, ArchiveObservation: a}, json.Deterministic(true))
			}
		},
		Restore: func(r RestoreObservation) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(restoreObsWire{Kind: obsKindRestore, RestoreObservation: r}, json.Deterministic(true))
			}
		},
		Quiesce: func(q QuiesceObservation) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(quiesceObsWire{Kind: obsKindQuiesce, QuiesceObservation: q}, json.Deterministic(true))
			}
		},
	})()
}

// UnmarshalJSON decodes a tagged JSON object written by MarshalJSON, rejecting
// unknown members, cross-variant fields, and invalid variant fields.
func (o *BackupObservation) UnmarshalJSON(data []byte) error {
	var head struct {
		Kind string `json:"kind"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return err
	}
	switch head.Kind {
	case obsKindArchive:
		var w archiveObsWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		o.Kind = w.ArchiveObservation
	case obsKindRestore:
		var w restoreObsWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		o.Kind = w.RestoreObservation
	case obsKindQuiesce:
		var w quiesceObsWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		o.Kind = w.QuiesceObservation
	default:
		return fmt.Errorf("backup observation has kind %q; valid kinds are archive, restore, and quiesce", head.Kind)
	}
	return o.Validate()
}

// BackupCausalPairRecord links a sequential tenant table write (First) with
// the Global SHARED table write (Second) that follows it, along with their
// respective marker IDs.
type BackupCausalPairRecord struct {
	First        BackupTableWrite `json:"first"`
	FirstMarker  int64            `json:"first_marker"`
	Second       BackupTableWrite `json:"second"`
	SecondMarker int64            `json:"second_marker"`
}

// Validate checks that First targets a tenant table, Second targets a SHARED
// table, both specify non-empty table names, and both carry non-zero markers.
func (r BackupCausalPairRecord) Validate() error {
	tenant, hasTenant := r.First.Tenant.Get()
	if !hasTenant || tenant == "" {
		return errors.New("backup causal pair first write requires a non-empty tenant")
	}
	if r.Second.Tenant.IsSome() {
		return errors.New("backup causal pair second write must target a SHARED table")
	}
	if r.First.Table == "" || r.Second.Table == "" {
		return errors.New("backup causal pair requires non-empty table names")
	}
	if r.FirstMarker == 0 || r.SecondMarker == 0 {
		return errors.New("backup causal pair requires non-zero markers")
	}
	return nil
}

// BackupSidecar persists pre-send commit-verification inputs and
// archive/restore/quiesce observations for one server life alongside its
// JSONL event stream.
type BackupSidecar struct {
	Life         int                      `json:"life"`
	PreSend      []BackupPreSendRecord    `json:"pre_send,omitempty"`
	CausalPairs  []BackupCausalPairRecord `json:"causal_pairs,omitempty"`
	Observations []BackupObservation      `json:"observations,omitempty"`
}

// Validate checks record ordering, action variants, and observations.
func (sc BackupSidecar) Validate() error {
	if sc.Life < 0 {
		return fmt.Errorf("backup sidecar life %d is negative", sc.Life)
	}
	for i, p := range sc.PreSend {
		if p.Index != i {
			return fmt.Errorf("backup sidecar pre_send[%d] has index %d", i, p.Index)
		}
		if p.Life != sc.Life {
			return fmt.Errorf("backup sidecar pre_send[%d] has life %d, want %d", i, p.Life, sc.Life)
		}
		if p.Op < 0 {
			return fmt.Errorf("backup sidecar pre_send[%d] has negative op %d", i, p.Op)
		}
		if p.EventIndex < 0 {
			return fmt.Errorf("backup sidecar pre_send[%d] has negative event_index %d", i, p.EventIndex)
		}
		if err := p.Action.Validate(); err != nil {
			return fmt.Errorf("backup sidecar pre_send[%d]: %w", i, err)
		}
	}
	for i, cp := range sc.CausalPairs {
		if err := cp.Validate(); err != nil {
			return fmt.Errorf("backup sidecar causal_pairs[%d]: %w", i, err)
		}
	}
	for i, obs := range sc.Observations {
		if err := obs.Validate(); err != nil {
			return fmt.Errorf("backup sidecar observations[%d]: %w", i, err)
		}
	}
	return nil
}

// WriteBackupSidecar validates and encodes sc deterministically as JSON.
func WriteBackupSidecar(w io.Writer, sc BackupSidecar) error {
	if err := sc.Validate(); err != nil {
		return err
	}
	b, err := json.Marshal(sc, json.Deterministic(true), jsontext.WithIndent("  "))
	if err != nil {
		return fmt.Errorf("encode backup sidecar for life %d: %w", sc.Life, err)
	}
	if _, err := w.Write(append(b, '\n')); err != nil {
		return fmt.Errorf("write backup sidecar for life %d: %w", sc.Life, err)
	}
	return nil
}

// ReadBackupSidecar decodes and validates a sidecar JSON document, rejecting
// unknown fields.
func ReadBackupSidecar(r io.Reader) (BackupSidecar, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return BackupSidecar{}, fmt.Errorf("read backup sidecar: %w", err)
	}
	var sc BackupSidecar
	if err := json.Unmarshal(data, &sc, json.RejectUnknownMembers(true)); err != nil {
		return BackupSidecar{}, fmt.Errorf("decode backup sidecar: %w", err)
	}
	if err := sc.Validate(); err != nil {
		return BackupSidecar{}, err
	}
	return sc, nil
}

// WriteBackupSidecarFile atomically writes sc to path via a sibling temp file
// and rename so a crash leaves either the previous complete file or the new one.
func WriteBackupSidecarFile(path string, sc BackupSidecar) error {
	var buf bytes.Buffer
	if err := WriteBackupSidecar(&buf, sc); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create backup sidecar directory for %s: %w", path, err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, buf.Bytes(), 0o644); err != nil {
		return fmt.Errorf("write temp backup sidecar %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("rename backup sidecar %s to %s: %w", tmp, path, err)
	}
	return nil
}

// ReadBackupSidecarFile reads and validates a sidecar JSON file from path.
func ReadBackupSidecarFile(path string) (BackupSidecar, error) {
	f, err := os.Open(path)
	if err != nil {
		return BackupSidecar{}, fmt.Errorf("open backup sidecar %s: %w", path, err)
	}
	sc, rerr := ReadBackupSidecar(f)
	cerr := f.Close()
	if err := errors.Join(rerr, cerr); err != nil {
		return BackupSidecar{}, err
	}
	return sc, nil
}

// BackupPrefix combines reconstructed operations from a possibly crash-truncated
// event stream with their pre-send verification inputs and sidecar observations.
type BackupPrefix struct {
	Ops          []Op
	PreSendByOp  map[int][]BackupPreSendRecord
	CausalPairs  []BackupCausalPairRecord
	UnendedOps   []int
	Observations []BackupObservation
}

// ReconstructBackupPrefix replays events via Ops (treating any invocation
// without EndRequest as Outcome Unknown with all Step inputs preserved) and
// retains every sidecar pre-send record grouped by Op in PreSendByOp,
// including records whose Op follows a truncated event tail, so the oracle
// can still verify any entry that committed before the reply or event line
// reached disk.
func ReconstructBackupPrefix(events []Event, sidecar BackupSidecar) (BackupPrefix, error) {
	if err := sidecar.Validate(); err != nil {
		return BackupPrefix{}, err
	}
	ops, err := Ops(events)
	if err != nil {
		return BackupPrefix{}, fmt.Errorf("reconstruct backup prefix: %w", err)
	}
	var unended []int
	for _, op := range ops {
		if op.Ended < 0 {
			unended = append(unended, op.ID)
		}
	}
	byOp := make(map[int][]BackupPreSendRecord, len(sidecar.PreSend))
	for _, p := range sidecar.PreSend {
		byOp[p.Op] = append(byOp[p.Op], p)
	}
	return BackupPrefix{
		Ops:          ops,
		PreSendByOp:  byOp,
		CausalPairs:  slices.Clone(sidecar.CausalPairs),
		UnendedOps:   unended,
		Observations: slices.Clone(sidecar.Observations),
	}, nil
}
