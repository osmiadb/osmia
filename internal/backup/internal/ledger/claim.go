package ledger

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

const (
	// logItemsPrefix matches log item keys log/0000000000... without listing
	// unrelated objects in the bucket.
	logItemsPrefix = "log/0000000000"
	// maxClaimAttempts bounds how many distinct item IDs Claim tries when
	// PutExclusiveOnce leaves log item 1 absent.
	maxClaimAttempts = 3
)

// MissingFirstItemError reports that log item 1 is absent while a later log
// item remains at the destination.
type MissingFirstItemError struct {
	LaterItem backupfmt.ObjectKey
}

func (e *MissingFirstItemError) Error() string {
	return dberr.Sprintf("backup destination is missing log item 1 while later log item %s exists", dberr.IdentOf(e.LaterItem)).String()
}

var errNoChange = errors.New("backup record unchanged")

// UnusedCheck attests that VerifyUnused passed Steps 1 and 2 for an empty
// record. It authorizes ClaimEmptyDir to proceed directly to Steps 3 and 4 once
// the caller holds the lock on a directory verified to be empty.
type UnusedCheck struct {
	verified bool
}

// VerifyUnused performs the read-only destination checks (log/1, legacy marker,
// later log items, and conditional-create probe) without reading or modifying
// records. Callers use it before creating a missing data directory so refusals
// leave nothing behind on disk.
func (l *Ledger) VerifyUnused(ctx context.Context) (UnusedCheck, error) {
	firstOpt, err := ReadFirstItem(ctx, l.store)
	if err != nil {
		return UnusedCheck{}, err
	}
	if first, exists := firstOpt.Get(); exists {
		return UnusedCheck{}, &ForeignDatabaseError{Owner: first.Item.ItemIdentity().DatabaseID()}
	}
	if err := l.verifyNoMarkerOrLaterItem(ctx); err != nil {
		return UnusedCheck{}, err
	}
	if err := l.probe(ctx); err != nil {
		return UnusedCheck{}, err
	}
	return UnusedCheck{verified: true}, nil
}

// ClaimEmptyDir performs Steps 3 and 4 after VerifyUnused passed and the caller
// acquired the lock on a directory verified to be empty. It refuses any record
// that already contains a KnownLog.
func (l *Ledger) ClaimEmptyDir(ctx context.Context, check UnusedCheck, now time.Time) (ids.DatabaseHistory, error) {
	if !check.verified {
		return ids.DatabaseHistory{}, errors.New("claim backup destination: unused check was not verified")
	}
	rec, err := l.records.Get()
	if err != nil {
		return ids.DatabaseHistory{}, err
	}
	if hasAnyKnownLog(rec) {
		return ids.DatabaseHistory{}, &LostError{msg: "backup record already knows a log, but Meta has no database identity"}
	}
	return l.claimSteps34(ctx, now)
}

// Claim claims an unused destination for a database that has no identity in
// Meta yet, or continues an open start already recorded in records. The caller
// must hold the data directory lock from before Claim is called until it
// returns. Claim refuses any record that already contains a KnownLog, because
// Meta already had an identity or another server already booted on this
// directory. Claim never settles the open start; Boot does so after Meta
// durably stores the returned identity.
func (l *Ledger) Claim(ctx context.Context, now time.Time) (ids.DatabaseHistory, error) {
	rec, err := l.records.Get()
	if err != nil {
		return ids.DatabaseHistory{}, err
	}
	if hasAnyKnownLog(rec) {
		return ids.DatabaseHistory{}, &LostError{msg: "backup record already knows a log, but Meta has no database identity"}
	}

	// Step 1: read log/1, the old-format marker, and one bounded list of
	// log/0000000000 after log/1 to detect a missing first record.
	firstOpt, err := ReadFirstItem(ctx, l.store)
	if err != nil {
		return ids.DatabaseHistory{}, err
	}
	if first, exists := firstOpt.Get(); exists {
		if open, ok := findMatchingOpenStart(rec, first.Item.ItemID()); ok {
			if first.Item.ItemIdentity() != open.Identity {
				return ids.DatabaseHistory{}, fmt.Errorf("claim backup destination: log item 1 identity %s does not match open start identity %s", first.Item.ItemIdentity(), open.Identity)
			}
			return open.Identity, nil
		}
		rerr := removeOpenStart(l.records, l.url)
		ferr := &ForeignDatabaseError{Owner: first.Item.ItemIdentity().DatabaseID()}
		if rerr != nil {
			return ids.DatabaseHistory{}, errors.Join(ferr, rerr)
		}
		return ids.DatabaseHistory{}, ferr
	}
	if err := l.verifyNoMarkerOrLaterItem(ctx); err != nil {
		return ids.DatabaseHistory{}, err
	}

	// Step 2: verify conditional create before writing anything locally.
	// When VerifyUnused already passed on this Ledger, probe is a no-op.
	if err := l.probe(ctx); err != nil {
		return ids.DatabaseHistory{}, err
	}
	return l.claimSteps34(ctx, now)
}

func (l *Ledger) claimSteps34(ctx context.Context, now time.Time) (ids.DatabaseHistory, error) {
	// Steps 3 and 4: persist a fresh item ID (reusing any open start identity
	// in the record), send log/1 once, and read it back regardless of result.
	var lastErr error
	for range maxClaimAttempts {
		identity, _, env, err := appendOpenStart(l.records, l.url, opt.None[ids.DatabaseHistory](), now)
		if err != nil {
			return ids.DatabaseHistory{}, err
		}
		sendErr := l.store.PutExclusiveOnce(ctx, backupfmt.FirstItemKey(), env)
		firstOpt, readErr := ReadFirstItem(ctx, l.store)
		if readErr != nil {
			return ids.DatabaseHistory{}, errors.Join(sendErr, readErr)
		}
		first, ok := firstOpt.Get()
		if !ok {
			lastErr = errors.Join(errors.New("claim backup destination: log item 1 is not present after its create"), sendErr)
			if cerr := ctx.Err(); cerr != nil {
				return ids.DatabaseHistory{}, errors.Join(lastErr, cerr)
			}
			continue
		}
		rec, err := l.records.Get()
		if err != nil {
			return ids.DatabaseHistory{}, err
		}
		if open, matched := findMatchingOpenStart(rec, first.Item.ItemID()); matched {
			if first.Item.ItemIdentity() != open.Identity {
				return ids.DatabaseHistory{}, fmt.Errorf("claim backup destination: log item 1 identity %s does not match open start identity %s", first.Item.ItemIdentity(), open.Identity)
			}
			return open.Identity, nil
		}
		rerr := removeOpenStart(l.records, l.url)
		ferr := classifyIdentityError(first.Item.ItemIdentity(), identity)
		if rerr != nil {
			return ids.DatabaseHistory{}, errors.Join(ferr, rerr)
		}
		return ids.DatabaseHistory{}, ferr
	}
	return ids.DatabaseHistory{}, lastErr
}

func (l *Ledger) verifyNoMarkerOrLaterItem(ctx context.Context) error {
	old, err := l.store.Get(ctx, backupfmt.MarkerKey())
	if err == nil {
		hdr, _, derr := backupfmt.DecodeEnvelope(old)
		if derr != nil {
			return fmt.Errorf("read old backup marker: %w", derr)
		}
		return &OldFormatError{Owner: hdr.DatabaseID}
	}
	if !errors.Is(err, objstore.ErrNotFound) {
		return err
	}
	laterOpt, err := findLaterLogItem(ctx, l.store)
	if err != nil {
		return err
	}
	if later, ok := laterOpt.Get(); ok {
		return &MissingFirstItemError{LaterItem: later}
	}
	return nil
}

func findLaterLogItem(ctx context.Context, store objstore.Reader) (opt.Val[backupfmt.ObjectKey], error) {
	page, err := store.ListPage(ctx, logItemsPrefix, opt.Some(objstore.SkipTo(backupfmt.FirstItemKey().String())), 1)
	if err != nil {
		return opt.None[backupfmt.ObjectKey](), err
	}
	if len(page.Objects) == 0 {
		return opt.None[backupfmt.ObjectKey](), nil
	}
	return opt.Some(page.Objects[0].Key), nil
}

func findMatchingOpenStart(rec backupfmt.BackupRecord, id backupfmt.ItemID) (backupfmt.OpenStart, bool) {
	for _, h := range rec.Histories {
		open, ok := h.State.(backupfmt.OpenStart)
		if ok && slices.Contains(open.SentItemIDs, id) {
			return open, true
		}
	}
	return backupfmt.OpenStart{}, false
}

func hasAnyKnownLog(rec backupfmt.BackupRecord) bool {
	return slices.ContainsFunc(rec.Histories, func(h backupfmt.LocalHistory) bool {
		_, isKnown := h.State.(backupfmt.KnownLog)
		return isKnown
	})
}

func removeOpenStart(records *RecordStore, url string) error {
	err := records.Update(func(rec *backupfmt.BackupRecord) error {
		next := withoutOpenStart(rec.Histories, url)
		if len(next) == len(rec.Histories) {
			return errNoChange
		}
		rec.Histories = next
		return nil
	})
	if errors.Is(err, errNoChange) {
		return nil
	}
	return err
}

// appendOpenStart persists a fresh item ID in the open start for url (reusing
// forced when set, otherwise the identity of an existing open start in the
// record, or a new random identity), preserving open starts for other URLs and
// earlier sent IDs for url.
func appendOpenStart(records *RecordStore, url string, forced opt.Val[ids.DatabaseHistory], now time.Time) (ids.DatabaseHistory, backupfmt.LocalHistory, []byte, error) {
	itemID, err := backupfmt.NewItemID(rand.Reader)
	if err != nil {
		return ids.DatabaseHistory{}, backupfmt.LocalHistory{}, nil, err
	}
	var chosen ids.DatabaseHistory
	var saved backupfmt.LocalHistory
	if err := records.Update(func(rec *backupfmt.BackupRecord) error {
		var existing opt.Val[backupfmt.OpenStart]
		for _, h := range rec.Histories {
			open, ok := h.State.(backupfmt.OpenStart)
			if !ok {
				continue
			}
			if h.URL == url {
				existing = opt.Some(open)
				break
			}
		}
		if f, ok := forced.Get(); ok {
			chosen = f
		} else if ex, ok := existing.Get(); ok {
			chosen = ex.Identity
		} else if idx := slices.IndexFunc(rec.Histories, func(h backupfmt.LocalHistory) bool {
			_, isOpen := h.State.(backupfmt.OpenStart)
			return isOpen
		}); idx >= 0 {
			chosen = rec.Histories[idx].State.(backupfmt.OpenStart).Identity
		} else {
			var rerr error
			chosen, rerr = ids.NewInitialDatabaseHistory(rand.Reader)
			if rerr != nil {
				return rerr
			}
		}
		sent := []backupfmt.ItemID{itemID}
		if ex, ok := existing.Get(); ok {
			kept := ex.SentItemIDs[max(0, len(ex.SentItemIDs)+1-backupfmt.MaxSentItemIDs):]
			sent = append(slices.Clone(kept), itemID)
		}
		entry := backupfmt.LocalHistory{
			URL: url,
			State: backupfmt.OpenStart{
				Identity:    chosen,
				SentItemIDs: sent,
			},
		}
		rec.Histories = pushHistory(withoutOpenStart(rec.Histories, url), entry)
		saved = cloneLocalHistory(entry)
		return nil
	}); err != nil {
		return ids.DatabaseHistory{}, backupfmt.LocalHistory{}, nil, err
	}
	env, err := encodeItem(backupfmt.StartItem{
		Version:   backupfmt.LogItemVersion,
		ID:        itemID,
		WrittenAt: backupfmt.UnixNanos(now.UnixNano()),
		Identity:  chosen,
		Current:   backupfmt.HistoryRef{Index: 1, ID: chosen.HistoryID()},
	})
	if err != nil {
		return ids.DatabaseHistory{}, backupfmt.LocalHistory{}, nil, err
	}
	return chosen, saved, env, nil
}
