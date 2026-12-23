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

// BackupActionKind classifies one client action recorded before send in a
// backup or quiesce sidecar.
type BackupActionKind string

const (
	BackupActionWrite           BackupActionKind = "write"
	BackupActionSharedReadWrite BackupActionKind = "shared_read_write"
	BackupActionOutboxEmit      BackupActionKind = "outbox_emit"
	BackupActionControl         BackupActionKind = "control"
	BackupActionScheduleTrigger BackupActionKind = "schedule_trigger"
)

func validBackupActionKind(k BackupActionKind) bool {
	switch k {
	case BackupActionWrite, BackupActionSharedReadWrite, BackupActionOutboxEmit, BackupActionControl, BackupActionScheduleTrigger:
		return true
	}
	return false
}

// BackupPreSendRecord holds all commit-verification inputs captured before a
// client request is transmitted, so oracle replay never depends on EndRequest.
type BackupPreSendRecord struct {
	Index      int              `json:"index"`
	Life       int              `json:"life"`
	Op         int              `json:"op"`
	EventIndex int              `json:"event_index"`
	Action     BackupActionKind `json:"action"`
	Tenant     string           `json:"tenant,omitempty"`
	Table      string           `json:"table,omitempty"`
	Key        int64            `json:"key,omitzero"`
	Value      opt.Val[string]  `json:"value,omitzero"`
	RefTable   opt.Val[string]  `json:"ref_table,omitzero"`
	RefKey     opt.Val[int64]   `json:"ref_key,omitzero"`
	Stream     opt.Val[string]  `json:"stream,omitzero"`
	SentAt     time.Time        `json:"sent_at,omitzero"`
	Marker     opt.Val[int64]   `json:"marker,omitzero"`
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

// RestoreObservation records one offline restore attempt and either the
// published directory metadata or a structured LSN-gap refusal.
type RestoreObservation struct {
	Life         int                          `json:"life"`
	At           int                          `json:"at"`
	Target       opt.Val[backupfmt.UnixNanos] `json:"target,omitzero"`
	Quiesce      bool                         `json:"quiesce,omitzero"`
	Clone        bool                         `json:"clone,omitzero"`
	NewDBID      opt.Val[ids.DatabaseID]      `json:"new_db_id,omitzero"`
	RestoredDir  string                       `json:"restored_dir,omitempty"`
	PausedAt     opt.Val[ids.EpochMicros]     `json:"paused_at,omitzero"`
	RefusedError opt.Val[string]              `json:"refused_error,omitzero"`
	GapShard     opt.Val[ids.ShardID]         `json:"gap_shard,omitzero"`
	GapFirst     opt.Val[logentry.LSN]        `json:"gap_first,omitzero"`
	GapLast      opt.Val[logentry.LSN]        `json:"gap_last,omitzero"`
}

func (RestoreObservation) backupObservationKind() {}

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
	if o.Kind == nil {
		return nil, errors.New("backup observation has no kind")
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
// unknown members and cross-variant fields.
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
		return nil
	case obsKindRestore:
		var w restoreObsWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		o.Kind = w.RestoreObservation
		return nil
	case obsKindQuiesce:
		var w quiesceObsWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		o.Kind = w.QuiesceObservation
		return nil
	default:
		return fmt.Errorf("backup observation has kind %q; valid kinds are archive, restore, and quiesce", head.Kind)
	}
}

// BackupSidecar persists pre-send commit-verification inputs and
// archive/restore/quiesce observations for one server life alongside its
// JSONL event stream.
type BackupSidecar struct {
	Life         int                   `json:"life"`
	PreSend      []BackupPreSendRecord `json:"pre_send,omitempty"`
	Observations []BackupObservation   `json:"observations,omitempty"`
}

// Validate checks record ordering, action tags, and non-nil observation kinds.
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
		if !validBackupActionKind(p.Action) {
			return fmt.Errorf("backup sidecar pre_send[%d] has invalid action %q", i, p.Action)
		}
	}
	for i, obs := range sc.Observations {
		if obs.Kind == nil {
			return fmt.Errorf("backup sidecar observations[%d] has no kind", i)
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
	UnendedOps   []int
	Observations []BackupObservation
}

// ReconstructBackupPrefix replays events via Ops (treating any invocation
// without EndRequest as Outcome Unknown with all Step inputs preserved) and
// joins every sidecar pre-send record whose Op is present in the prefix.
// Sidecar pre-send records that follow a truncated event tail are retained in
// PreSendByOp so the oracle can still verify any entry that committed before
// the reply or event line reached disk.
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
		UnendedOps:   unended,
		Observations: slices.Clone(sidecar.Observations),
	}, nil
}
