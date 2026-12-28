package ledger

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// maxHistories bounds the number of destinations retained in a BackupRecord.
// A data directory that forgot a destination cannot continue it.
const maxHistories = 8

// Local keeps the record of the data directory. Save makes data durable before
// it returns, Remove durably deletes the record file (returning nil when it is
// already absent), and a data directory that goes back to an earlier state
// takes the record back with it. Path names the record in errors.
type Local interface {
	Path() string
	Load() (opt.Val[[]byte], error)
	Save(data []byte) error
	Remove() error
}

// RecordStore owns the backup record file in one open data directory. It needs
// no destination store or URL, loads the file once on first access, and is safe
// for concurrent use.
//
// # Invariants
//
//   - Callers never share memory with the owner's record, including nested
//     history entries and sent-ID slices, on reads or after updates.
//   - mu covers only the caller callback, encoding, and the local file write.
//     It is never held across requests to a backup destination.
//   - Update is durable when it returns. If the callback, encoding, or local
//     write fails, the in-memory record remains unchanged.
//   - updateMemory applies in-memory knowledge updates for Ledger without
//     syncing the file, so a commit stays one synced write.
//   - markSettled caches whether BackupSource is absent or already carries a
//     durable FirstLocalChange timestamp, and is set to true for a mark only
//     after Save succeeds.
type RecordStore struct {
	local Local
	// mu is a capacity-1 channel lock so contention is durably blocked in
	// testing/synctest bubbles while keeping mutex happens-before semantics.
	mu          chan struct{}
	loaded      bool
	rec         backupfmt.BackupRecord
	markSettled atomic.Bool
}

// NewRecordStore returns a RecordStore backed by local. It performs no I/O
// until first use.
func NewRecordStore(local Local) *RecordStore {
	return &RecordStore{local: local, mu: make(chan struct{}, 1)}
}

func (s *RecordStore) lock()   { s.mu <- struct{}{} }
func (s *RecordStore) unlock() { <-s.mu }

// Get returns a deep copy of the record, loading the local file once on first
// access.
func (s *RecordStore) Get() (backupfmt.BackupRecord, error) {
	s.lock()
	defer s.unlock()
	if err := s.loadLocked(); err != nil {
		return backupfmt.BackupRecord{}, err
	}
	return cloneBackupRecord(s.rec), nil
}

// HasDestination loads the record if needed and reports whether the data
// directory owns a backup destination: it names a destination history, or it
// holds a won takeover, whose draft the next start promotes to the first
// history. A sending or asked takeover does not count: it owns nothing until it
// wins, and CheckRecordForOpen refuses to open such a data directory.
func (s *RecordStore) HasDestination() (bool, error) {
	rec, err := s.Get()
	if err != nil {
		return false, err
	}
	switch rec.Takeover.(type) {
	case backupfmt.TakeoverWon:
		return true, nil
	case backupfmt.TakeoverNone, backupfmt.TakeoverSending, backupfmt.TakeoverAsked:
		return len(rec.Histories) > 0, nil
	default:
		return false, fmt.Errorf("check backup destination: unknown takeover state %T", rec.Takeover)
	}
}

// OpenStartName returns the destination name of the newest open start entry, or
// none when the record holds no open start.
func (s *RecordStore) OpenStartName() (opt.Val[string], error) {
	rec, err := s.Get()
	if err != nil {
		return opt.None[string](), err
	}
	for _, h := range rec.Histories {
		if _, isOpen := h.State.(backupfmt.OpenStart); isOpen {
			return opt.Some(h.URL), nil
		}
	}
	return opt.None[string](), nil
}

// Update calls fn on a deep copy of the record, encodes and durably saves the
// result (or removes the local record file when the result is empty), and
// commits a deep copy to memory only if fn, encoding, and the local write or
// removal all succeed. Callers must not perform network I/O inside fn.
func (s *RecordStore) Update(fn func(*backupfmt.BackupRecord) error) error {
	s.lock()
	defer s.unlock()
	if err := s.loadLocked(); err != nil {
		return err
	}
	next := cloneBackupRecord(s.rec)
	if err := fn(&next); err != nil {
		return err
	}
	if isEmptyRecord(next) {
		if !isEmptyRecord(s.rec) {
			if err := s.local.Remove(); err != nil {
				return err
			}
			s.rec = backupfmt.BackupRecord{Version: backupfmt.BackupRecordVersion}
			s.markSettled.Store(!needsLocalChangeMark(s.rec))
		}
		return nil
	}
	data, err := encodeRecord(next)
	if err != nil {
		return err
	}
	if err := s.local.Save(data); err != nil {
		return err
	}
	s.rec = cloneBackupRecord(next)
	s.markSettled.Store(!needsLocalChangeMark(s.rec))
	return nil
}

// MarkLocalChange durably records at as the first client-initiated change on a
// restored data directory when BackupSource is present without a mark. When
// BackupSource is absent or the mark is already durable, it returns nil with
// no disk I/O. Concurrent callers wait until the first write completes.
func (s *RecordStore) MarkLocalChange(at time.Time) error {
	if s.markSettled.Load() {
		return nil
	}
	s.lock()
	defer s.unlock()
	if err := s.loadLocked(); err != nil {
		return err
	}
	src, hasSrc := s.rec.Source.Get()
	if !hasSrc || src.FirstLocalChange.IsSome() {
		s.markSettled.Store(true)
		return nil
	}
	next := cloneBackupRecord(s.rec)
	src.FirstLocalChange = opt.Some(backupfmt.UnixNanos(at.UTC().UnixNano()))
	next.Source = opt.Some(src)
	data, err := encodeRecord(next)
	if err != nil {
		return err
	}
	if err := s.local.Save(data); err != nil {
		return err
	}
	s.rec = cloneBackupRecord(next)
	s.markSettled.Store(true)
	return nil
}

func needsLocalChangeMark(rec backupfmt.BackupRecord) bool {
	src, hasSrc := rec.Source.Get()
	return hasSrc && !src.FirstLocalChange.IsSome()
}

// isEmptyRecord reports whether rec holds nothing worth keeping in a file.
func isEmptyRecord(rec backupfmt.BackupRecord) bool {
	switch rec.Takeover.(type) {
	case backupfmt.TakeoverNone, nil:
		return len(rec.Histories) == 0 && !rec.Source.IsSome() && !rec.Superseded.IsSome()
	case backupfmt.TakeoverSending, backupfmt.TakeoverAsked, backupfmt.TakeoverWon:
		return false
	default:
		panic(fmt.Sprintf("unknown takeover state %T", rec.Takeover))
	}
}

// updateMemory applies fn to a deep copy of the record in memory without
// writing the local file. Ledger.publish is its only caller: accept publishes
// each commit of a booted Ledger, and finishBoot publishes what a successful
// Boot accepted.
func (s *RecordStore) updateMemory(fn func(*backupfmt.BackupRecord)) error {
	s.lock()
	defer s.unlock()
	if err := s.loadLocked(); err != nil {
		return err
	}
	next := cloneBackupRecord(s.rec)
	fn(&next)
	s.rec = cloneBackupRecord(next)
	s.markSettled.Store(!needsLocalChangeMark(s.rec))
	return nil
}

func (s *RecordStore) loadLocked() error {
	if s.loaded {
		return nil
	}
	rec, err := loadRecord(s.local)
	if err != nil {
		return err
	}
	s.rec = rec
	s.loaded = true
	s.markSettled.Store(!needsLocalChangeMark(s.rec))
	return nil
}

func cloneBackupRecord(rec backupfmt.BackupRecord) backupfmt.BackupRecord {
	if rec.Histories != nil {
		histories := make([]backupfmt.LocalHistory, len(rec.Histories))
		for i, h := range rec.Histories {
			histories[i] = cloneLocalHistory(h)
		}
		rec.Histories = histories
	}
	rec.Takeover = cloneTakeoverState(rec.Takeover)
	return rec
}

func cloneTakeoverState(state backupfmt.TakeoverState) backupfmt.TakeoverState {
	switch st := state.(type) {
	case backupfmt.TakeoverNone, nil:
		return backupfmt.TakeoverNone{}
	case backupfmt.TakeoverSending:
		return st
	case backupfmt.TakeoverAsked:
		st.StartBytes = bytes.Clone(st.StartBytes)
		return st
	case backupfmt.TakeoverWon:
		st.StartBytes = bytes.Clone(st.StartBytes)
		return st
	default:
		panic(fmt.Sprintf("unknown takeover state %T", state))
	}
}

func cloneLocalHistory(h backupfmt.LocalHistory) backupfmt.LocalHistory {
	switch st := h.State.(type) {
	case backupfmt.KnownLog:
		st.SentCommitIDs = slices.Clone(st.SentCommitIDs)
		h.State = st
	case backupfmt.OpenStart:
		st.SentItemIDs = slices.Clone(st.SentItemIDs)
		h.State = st
	case nil:
	default:
		panic(fmt.Sprintf("unknown local history state %T", h.State))
	}
	return h
}

// loadRecord returns the record of a data directory, or an empty BackupRecord
// when none exists yet. A record that cannot be read or decoded is corrupted
// data, and the error names it.
func loadRecord(local Local) (backupfmt.BackupRecord, error) {
	corrupted := func(cause error) (backupfmt.BackupRecord, error) {
		return backupfmt.BackupRecord{}, diskerr.Corrupted(fmt.Errorf("read backup record %s: %w", local.Path(), cause))
	}
	data, err := local.Load()
	if err != nil {
		return corrupted(err)
	}
	raw, ok := data.Get()
	if !ok {
		return backupfmt.BackupRecord{
			Version:  backupfmt.BackupRecordVersion,
			Takeover: backupfmt.TakeoverNone{},
		}, nil
	}
	_, payload, err := backupfmt.DecodeEnvelope(raw)
	if err != nil {
		return corrupted(err)
	}
	rec, err := backupfmt.DecodeBackupRecord(payload)
	if err != nil {
		return corrupted(err)
	}
	return rec, nil
}

// encodeRecord wraps rec in the backup object envelope.
func encodeRecord(rec backupfmt.BackupRecord) ([]byte, error) {
	// EncodeBackupRecord validates rec, so it goes first.
	payload, err := backupfmt.EncodeBackupRecord(rec)
	if err != nil {
		return nil, err
	}
	dbID, err := recordDatabaseID(rec)
	if err != nil {
		return nil, err
	}
	return backupfmt.EncodeEnvelope(dbID, payload)
}

func recordDatabaseID(rec backupfmt.BackupRecord) (ids.DatabaseID, error) {
	if len(rec.Histories) > 0 {
		switch st := rec.Histories[0].State.(type) {
		case backupfmt.OpenStart:
			return st.Identity.DatabaseID(), nil
		case backupfmt.KnownLog:
			if st.LastItem.Item != nil {
				return st.LastItem.Item.ItemIdentity().DatabaseID(), nil
			}
		}
	}
	if src, ok := rec.Source.Get(); ok {
		return src.DatabaseID, nil
	}
	if sup, ok := rec.Superseded.Get(); ok {
		return sup.Identity.DatabaseID(), nil
	}
	switch st := rec.Takeover.(type) {
	case backupfmt.TakeoverSending:
		return st.Draft.Summary.DatabaseID, nil
	case backupfmt.TakeoverAsked:
		return st.Draft.Summary.DatabaseID, nil
	case backupfmt.TakeoverWon:
		return st.Identity.DatabaseID(), nil
	}
	return ids.DatabaseID{}, errors.New("encode backup record: no database ID in record")
}

func pushHistory(list []backupfmt.LocalHistory, h backupfmt.LocalHistory) []backupfmt.LocalHistory {
	out := slices.Insert(slices.Clone(list), 0, h)
	return out[:min(len(out), maxHistories)]
}

// withoutOpenStart returns list without the open start of url.
func withoutOpenStart(list []backupfmt.LocalHistory, url string) []backupfmt.LocalHistory {
	return slices.DeleteFunc(slices.Clone(list), func(h backupfmt.LocalHistory) bool {
		_, isOpen := h.State.(backupfmt.OpenStart)
		return h.URL == url && isOpen
	})
}

// placeKnownLog replaces any existing entry for kl.DestinationID, removes any
// open start for entry.URL or matching kl.DestinationID, and places entry at
// index 0 while preserving all other entries and rec.Source.
func placeKnownLog(rec *backupfmt.BackupRecord, entry backupfmt.LocalHistory, kl backupfmt.KnownLog) {
	firstItemID := backupfmt.ItemID(kl.DestinationID)
	others := make([]backupfmt.LocalHistory, 0, len(rec.Histories))
	for _, h := range rec.Histories {
		switch st := h.State.(type) {
		case backupfmt.KnownLog:
			if st.DestinationID == kl.DestinationID {
				continue
			}
		case backupfmt.OpenStart:
			if h.URL == entry.URL || slices.Contains(st.SentItemIDs, firstItemID) {
				continue
			}
		}
		others = append(others, h)
	}
	rec.Histories = pushHistory(others, cloneLocalHistory(entry))
}

// removeOpenStartsForOtherIdentity drops every open-start-only history entry
// whose identity differs from keep.
func removeOpenStartsForOtherIdentity(list []backupfmt.LocalHistory, keep ids.DatabaseHistory) []backupfmt.LocalHistory {
	return slices.DeleteFunc(slices.Clone(list), func(h backupfmt.LocalHistory) bool {
		open, isOpen := h.State.(backupfmt.OpenStart)
		return isOpen && open.Identity != keep
	})
}
