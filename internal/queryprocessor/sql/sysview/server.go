package sysview

import (
	"bytes"
	"math"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/tzdata"
	"github.com/osmiadb/osmia/internal/version"
)

// readServer reads system.server: one row, with the versions of the build
// and the state of the server of c.
//
// The server writes the disk format of its build, and has no older format
// to go back to: finalized is TRUE, and min_downgrade_version is the version
// of the build. backup_pending_wal_bytes, backup_lag, backup_halt_reason,
// backup_restorable_from, and backup_restorable_to read the backup shipper's
// Stats accessor, reporting 0 and NULL when no backup destination is
// configured (and NULL until a restorable commit completes). A server in
// memory has no data directory, and NULL for disk_free_bytes. outbox_paused is
// the state of the catalog at the snapshot of the statement.
func readServer(c *Context, yield func(row systemviews.ServerRow[types.Value]) error) error {
	control, err := catalog.Get(c.controlState).ControlState()
	if err != nil {
		return err
	}
	free := types.Null()
	if c.Server.DiskFree != nil {
		n, err := c.Server.DiskFree()
		if err != nil {
			return err
		}
		if b, ok := n.Get(); ok {
			free = types.Uint64Value(b)
		}
	}
	var stopBytes uint64
	if c.Server.DiskWriteStopBytes != nil {
		stopBytes = c.Server.DiskWriteStopBytes()
	}
	var spaceLow bool
	if c.Server.DiskSpaceLow != nil {
		spaceLow = c.Server.DiskSpaceLow()
	}
	limit := types.Null()
	if l := c.Server.MemoryLimit; l > 0 && l < math.MaxInt64 {
		limit = types.Uint64Value(uint64(l))
	}
	var (
		dbUUID   uuid.UUID
		histNum  uint64
		histUUID uuid.UUID
	)
	if c.Server.DatabaseHistory != nil {
		if dh, ok := c.Server.DatabaseHistory().Get(); ok {
			dbUUID = uuid.UUID(dh.DatabaseID().Bytes())
			histNum = uint64(dh.Number())
			histUUID = uuid.UUID(dh.HistoryID().Bytes())
		}
	} else if c.Server.DatabaseID != nil {
		if id, ok := c.Server.DatabaseID().Get(); ok {
			dbUUID = uuid.UUID(id.Bytes())
		}
	}
	var pendingWAL uint64
	backupLag := types.Null()
	backupHaltReason := types.Null()
	backupRestorableFrom := types.Null()
	backupRestorableTo := types.Null()
	if c.Server.BackupStats != nil {
		st := c.Server.BackupStats()
		pendingWAL = st.PendingWALBytes
		if lag, ok := st.Lag.Get(); ok {
			micros := min(max(0, lag.Microseconds()), timeval.MaxIntervalMicros)
			if iv, ok := timeval.IntervalFromMicros(micros); ok {
				backupLag = types.IntervalValue(iv)
			}
		}
		if hr, ok := st.HaltReason.Get(); ok {
			backupHaltReason = types.StringValue(backupHaltReasonString(hr))
		}
		if t, ok := st.RestorableFrom.Get(); ok {
			backupRestorableFrom = timestampOrNull(t)
		}
		if t, ok := st.RestorableTo.Get(); ok {
			backupRestorableTo = timestampOrNull(t)
		}
	}
	return yield(systemviews.ServerRow[types.Value]{
		Version:               types.StringValue(version.String()),
		FormatVersion:         types.Uint64Value(version.FormatVersion()),
		FeatureLevel:          types.Uint64Value(uint64(version.FeatureLevel())),
		Finalized:             types.BoolValue(true),
		MinDowngradeVersion:   types.StringValue(version.String()),
		TzdataVersion:         types.StringValue(tzdata.Version()),
		UnicodeVersion:        types.StringValue(version.UnicodeVersion()),
		DiskFreeBytes:         free,
		DiskWriteStopBytes:    types.Uint64Value(stopBytes),
		DiskSpaceLow:          types.BoolValue(spaceLow),
		BackupPendingWalBytes: types.Uint64Value(pendingWAL),
		BackupLag:             backupLag,
		DatabaseId:            types.UUIDValue(dbUUID),
		HistoryNumber:         types.Uint64Value(histNum),
		HistoryId:             types.UUIDValue(histUUID),
		BackupHaltReason:      backupHaltReason,
		BackupRestorableFrom:  backupRestorableFrom,
		BackupRestorableTo:    backupRestorableTo,
		InMemory:              types.BoolValue(c.Server.InMemory),
		MemoryLimitBytes:      limit,
		OutboxPaused:          types.BoolValue(control.OutboxPaused),
		BackgroundPaused:      types.BoolValue(control.BackgroundPaused),
	})
}

func backupHaltReasonString(hr BackupHaltReason) string {
	switch hr {
	case BackupHaltHistoryConflict:
		return "HISTORY_CONFLICT"
	case BackupHaltDestinationMissing:
		return "DESTINATION_MISSING"
	case BackupHaltDestinationInUse:
		return "DESTINATION_IN_USE"
	}
	return ""
}

func timestampOrNull(t time.Time) types.Value {
	u := t.UTC()
	ts, err := timeval.TimestampFromUnix(u.Unix(), int32(u.Nanosecond()))
	if err != nil {
		return types.Null()
	}
	return types.TimestampValue(ts)
}

// controlState reads the value of the control_state key, as the statement
// reads it. key is that key, which has no part after its tag.
func (c *Context) controlState(key []byte) (value []byte, found bool, err error) {
	err = c.names()(key, keys.ControlState.End(), func(k, v []byte) error {
		if bytes.Equal(k, key) {
			value, found = bytes.Clone(v), true
		}
		return nil
	})
	return value, found, err
}
