package ledger

import (
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// maxHistories bounds the number of destinations retained in a BackupRecord.
// A data directory that forgot a destination cannot continue it.
const maxHistories = 8

// Local keeps the record of the data directory. Save makes data durable before
// it returns, and a data directory that goes back to an earlier state takes the
// record back with it.
type Local interface {
	Load() (opt.Val[[]byte], error)
	Save(data []byte) error
}

// LoadRecord returns the record of a data directory, or an empty BackupRecord
// when none exists yet.
func LoadRecord(local Local) (backupfmt.BackupRecord, error) {
	data, err := local.Load()
	if err != nil {
		return backupfmt.BackupRecord{}, err
	}
	raw, ok := data.Get()
	if !ok {
		return backupfmt.BackupRecord{Version: backupfmt.BackupRecordVersion}, nil
	}
	_, payload, err := backupfmt.DecodeEnvelope(raw)
	if err != nil {
		return backupfmt.BackupRecord{}, fmt.Errorf("read backup record: %w", err)
	}
	rec, err := backupfmt.DecodeBackupRecord(payload)
	if err != nil {
		return backupfmt.BackupRecord{}, fmt.Errorf("read backup record: %w", err)
	}
	return rec, nil
}

// EncodeRecord wraps rec in the backup object envelope.
func EncodeRecord(rec backupfmt.BackupRecord) ([]byte, error) {
	dbID, err := recordDatabaseID(rec)
	if err != nil {
		return nil, err
	}
	payload, err := backupfmt.EncodeBackupRecord(rec)
	if err != nil {
		return nil, err
	}
	return backupfmt.EncodeEnvelope(dbID, payload)
}

func recordDatabaseID(rec backupfmt.BackupRecord) (ids.DatabaseID, error) {
	if len(rec.Histories) > 0 {
		h := rec.Histories[0]
		if pend, ok := h.PendingItem.Get(); ok {
			return pend.Identity.DatabaseID(), nil
		}
		if last, ok := h.LastItem.Get(); ok {
			return last.Item.ItemIdentity().DatabaseID(), nil
		}
	}
	if src, ok := rec.Source.Get(); ok {
		return src.DatabaseID, nil
	}
	return ids.DatabaseID{}, errors.New("encode backup record: no database ID in record")
}

func pushHistory(list []backupfmt.LocalHistory, h backupfmt.LocalHistory) []backupfmt.LocalHistory {
	out := slices.Insert(slices.Clone(list), 0, h)
	return out[:min(len(out), maxHistories)]
}
