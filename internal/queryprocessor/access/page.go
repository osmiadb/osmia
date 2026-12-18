package access

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// PageScanMaxBytes is the per-page scanned-byte cutoff for key-ordered
// pagination (64 MiB). The first entry is read unconditionally; before each
// subsequent entry, if scanned bytes would exceed this limit, the scan stops
// without error and returns a continuation token.
const PageScanMaxBytes int64 = 64 << 20

// smallPageScanBytes is the cutoff of a page when a test turns on the small
// cutoff of the test-only build: a load of small rows then reaches the
// cutoff, also before the first row of WHERE of a page.
const smallPageScanBytes = 256

// pageScanLimit returns the cutoff of a page whose options set no
// ScanLimit.
func pageScanLimit() int64 { return testport.PageScanThreshold(PageScanMaxBytes, smallPageScanBytes) }

// PageBoundary describes a logical key boundary from a page_token combined
// with single-equality WHERE prefix values.
type PageBoundary struct {
	// ColValues holds column values indexed by table column position.
	ColValues []types.Value
	// HasCol[pos] is true when ColValues[pos] is populated.
	HasCol []bool
	// Inclusive is true when the boundary key itself is included in the scan.
	Inclusive bool
}

// PageScanOptions configures ScanPage.
type PageScanOptions struct {
	// Reverse scans KV entries in descending key order when true.
	Reverse bool
	// Boundary narrows the scan to entries past (or at, when Inclusive) the
	// boundary key. Nil starts from the beginning (or end, when Reverse) of
	// the range.
	Boundary *PageBoundary
	// Where optionally filters a scan of the primary key or of a UNIQUE
	// constraint by a 3-valued bitmap predicate.
	Where *BitmapExpr
	// LazyLinks optionally adds adaptive cross-link predicates evaluated
	// alongside Where (pull-back when |B_target| <= |B_local|, lazy memoized
	// probe otherwise).
	LazyLinks []AdaptiveLinkPred
	// ScanLimit overrides PageScanMaxBytes when positive; PageScanNoLimit
	// disables the scanned-byte cutoff.
	ScanLimit int64
	// NonNullKey passes over the entries of a UNIQUE constraint that hold
	// NULL, as it passes over the rows out of Where: no row of the scan
	// holds NULL in the columns of the constraint. It reads no row of such
	// an entry, unless the scan stops past ScanLimit right after it.
	NonNullKey bool
}

// PageAction controls ScanPage after each processed entry.
type PageAction uint8

const (
	// PageContinue keeps scanning normal entries.
	PageContinue PageAction = iota
	// PageLookahead switches to 1-entry raw lookahead mode: the next raw key
	// in range sets HasMore and stops the scan without counting toward
	// ScanLimit, fetching base rows, or invoking fn.
	PageLookahead
	// PageStop stops the scan immediately.
	PageStop
)

// PageScanResult reports the outcome of ScanPage.
type PageScanResult struct {
	// HasMore is true when either 1-entry raw lookahead saw another entry in
	// range or the scan-byte cutoff stopped before exhausting all spans.
	HasMore bool
	// CutOff is true when the scan-byte cutoff stopped the scan.
	CutOff bool
	// LastScannedRow holds the decoded row values of the last entry scanned
	// before a cutoff (valid when CutOff is true). For an entry of a UNIQUE
	// constraint, it holds each column of the row, also when the scan passed
	// over the row, and the values of the entry in the columns of the
	// constraint.
	LastScannedRow []types.Value
	// ScannedBytes is the total scanned bytes counted toward ScanLimit.
	ScannedBytes int64
}

var errPageStop = errors.New("page scan stopped")

// keyAfter returns the smallest byte slice strictly greater than k.
func keyAfter(k []byte) []byte {
	out := make([]byte, len(k)+1)
	copy(out, k)
	return out
}

func invalidPageBoundary() error {
	return dberr.New(reasons.InvalidValue, "the page_token is not valid")
}

// boundarySpan computes the KV span [Start, End) covering the exact key (or
// key prefix when all PK columns precede trailing index columns) for b. A
// scan of one tenant reads one value of the tenant column, which b can
// leave out.
func boundarySpan(t Table, k catalog.Key, b *PageBoundary) (keyspace.Span, error) {
	if t.Def.HasTenant() && !t.EveryTenant() {
		pos, found := t.Def.ColumnIndex(t.Def.TenantColumn)
		if found && !b.HasCol[pos] {
			v, err := t.tenantValue()
			if err != nil {
				return keyspace.Span{}, err
			}
			b = &PageBoundary{ColValues: slices.Clone(b.ColValues), HasCol: slices.Clone(b.HasCol), Inclusive: b.Inclusive}
			b.ColValues[pos], b.HasCol[pos] = v, true
		}
	}
	if k.Kind == catalog.PrimaryKeyKind {
		pk := make([]types.Value, len(t.Def.PrimaryKey.Columns))
		for i, id := range t.Def.PrimaryKey.Columns {
			pos, found := t.Def.ColumnIndex(id)
			if !found || !b.HasCol[pos] {
				return keyspace.Span{}, invalidPageBoundary()
			}
			v := b.ColValues[pos]
			if v.IsNull() || !keyHolds(t.Def.Columns[pos].Type, v) {
				return keyspace.Span{}, invalidPageBoundary()
			}
			pk[i] = v
		}
		key, err := t.RowKey(pk)
		if err != nil {
			return keyspace.Span{}, invalidPageBoundary()
		}
		return keyspace.Span{Start: key, End: keyAfter(key)}, nil
	}

	e, err := t.entryKeysOf(k)
	if err != nil {
		return keyspace.Span{}, err
	}
	allCols := true
	prefixLen := 0
	for i, c := range e.columns {
		if !b.HasCol[c.pos] {
			allCols = false
			break
		}
		prefixLen = i + 1
	}
	if !allCols {
		// Verify every primary key column is covered in the prefix so the
		// prefix uniquely identifies at most one row.
		covered := make([]bool, len(t.Def.Columns))
		for i := range prefixLen {
			covered[e.columns[i].pos] = true
		}
		for _, id := range t.Def.PrimaryKey.Columns {
			pos, found := t.Def.ColumnIndex(id)
			if !found || !covered[pos] {
				return keyspace.Span{}, invalidPageBoundary()
			}
		}
		colVals := make([]types.Value, prefixLen)
		for i := range prefixLen {
			v := b.ColValues[e.columns[i].pos]
			if !v.IsNull() && !keyHolds(e.columns[i].typ, v) {
				return keyspace.Span{}, invalidPageBoundary()
			}
			colVals[i] = v
		}
		sp, err := e.span(colVals)
		if err != nil {
			return keyspace.Span{}, invalidPageBoundary()
		}
		return sp, nil
	}

	colVals := make([]types.Value, len(e.columns))
	for i, c := range e.columns {
		v := b.ColValues[c.pos]
		if !v.IsNull() && !keyHolds(c.typ, v) {
			return keyspace.Span{}, invalidPageBoundary()
		}
		colVals[i] = v
	}
	pkVals := make([]types.Value, len(t.Def.PrimaryKey.Columns))
	for i, id := range t.Def.PrimaryKey.Columns {
		pos, found := t.Def.ColumnIndex(id)
		if !found || !b.HasCol[pos] {
			return keyspace.Span{}, invalidPageBoundary()
		}
		v := b.ColValues[pos]
		if v.IsNull() || !keyHolds(t.Def.Columns[pos].Type, v) {
			return keyspace.Span{}, invalidPageBoundary()
		}
		pkVals[i] = v
	}
	entryVals, err := e.values(colVals)
	if err != nil {
		return keyspace.Span{}, invalidPageBoundary()
	}
	pkKeyVals, err := keyValues(t.Def, pkVals)
	if err != nil {
		return keyspace.Span{}, invalidPageBoundary()
	}
	key, err := tablekey.UniqueEntryKey(t.Def.ID, ids.ConstraintID(k.ID), e.kt, entryVals, pkKeyVals)
	if err != nil {
		return keyspace.Span{}, invalidPageBoundary()
	}
	return keyspace.Span{Start: key, End: keyAfter(key)}, nil
}

// ScanPage performs a key-ordered paginated scan over the spans of r in t.
// It clips spans against opts.Boundary, skips non-overlapping spans without
// scanning or recording them, enforces the per-page scanned-byte cutoff
// (reading the first entry unconditionally), supports 1-entry raw lookahead
// excluded from the byte cutoff, and records only the touched half-open KV
// range and fetched base row point reads in tx under src.
func ScanPage(tx ReverseTxn, acct *account.Statement, t Table, r Range, src catalog.ReadSource, opts PageScanOptions, fn func(row Row, size int) (PageAction, error)) (PageScanResult, error) {
	scanLimit := opts.ScanLimit
	if scanLimit == 0 {
		scanLimit = pageScanLimit()
	}
	var clipLower, clipUpper []byte
	if opts.Boundary != nil {
		bSpan, err := boundarySpan(t, r.Key, opts.Boundary)
		if err != nil {
			return PageScanResult{}, err
		}
		if !opts.Reverse {
			if opts.Boundary.Inclusive {
				clipLower = bSpan.Start
			} else {
				clipLower = bSpan.End
			}
		} else {
			if opts.Boundary.Inclusive {
				clipUpper = bSpan.End
			} else {
				clipUpper = bSpan.Start
			}
		}
	}

	var entries *entryKeys
	if r.Key.Kind != catalog.PrimaryKeyKind {
		var err error
		entries, err = t.entryKeysOf(r.Key)
		if err != nil {
			return PageScanResult{}, err
		}
	}

	var (
		res            PageScanResult
		mode           = PageContinue
		scannedEntries int
		spanCount      int
		whereBM        *bitmap.RoaringBitmap
		lazyProbes     []*lazyLinkProbe
		// passed is the key of the entry of a UNIQUE constraint whose row
		// the scan passed over last, when no later entry gave
		// LastScannedRow. A cutoff right after it gives the values of its
		// row.
		passed []byte
	)
	if opts.Where != nil || len(opts.LazyLinks) > 0 {
		adaptScope := acct.Scope()
		defer adaptScope.Release()
		if !catalog.HasBitmapIndexes(t.Def) {
			probes, empty, err := prepareNoBitmapLazyProbes(tx, acct, adaptScope, opts.LazyLinks, &res.ScannedBytes)
			if err != nil {
				return PageScanResult{}, err
			}
			defer func() {
				for _, p := range probes {
					p.release()
				}
			}()
			if empty {
				return res, nil
			}
			lazyProbes = probes
		} else {
			st, err := prepareAdaptiveLinks(tx, acct, adaptScope, t, opts.Where, opts.LazyLinks)
			if err != nil {
				return PageScanResult{}, err
			}
			defer st.release()
			res.ScannedBytes += st.scannedBytes
			if st.empty {
				return res, nil
			}
			if st.localBM != nil {
				whereBM = st.localBM.bm
			}
			lazyProbes = st.probes
		}
	}

	// inWhere reports whether the row with the value rowVal is in whereBM.
	inWhere := func(rowVal []byte) (bool, error) {
		rowID, _, err := decodeRowIDPrefix(t.Def.ID, rowVal)
		if err != nil {
			return false, err
		}
		return whereBM.Contains(rowID), nil
	}
	// entryRow returns the value of the row with the key rowKey of the entry
	// with the key key.
	entryRow := func(key, rowKey []byte) ([]byte, error) {
		rowVal, found, err := tx.Lookup(rowKey)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("the entry %x of the key %+v of the table %d has no row at %x", key, r.Key, t.Def.ID, rowKey)
		}
		return rowVal, nil
	}
	// lookaheadKeeps reports whether the entry of the lookahead with the key
	// key and the value value is a row of the page: a row in whereBM that
	// passes lazyProbes, whose entry of a UNIQUE constraint holds no NULL
	// for NonNullKey. The range of the entries holds the row of a primary
	// key entry. A probe reads the values of the row of a UNIQUE entry, so
	// the probe records the read of the row.
	lookaheadKeeps := func(key, value []byte) (bool, error) {
		rowKey, rowVal := key, value
		if entries != nil {
			var entryVals []tablekey.EntryValue
			var err error
			if rowKey, entryVals, err = entries.decodeEntry(key); err != nil {
				return false, err
			}
			if opts.NonNullKey && slices.ContainsFunc(entryVals, tablekey.EntryValue.IsNull) {
				return false, nil
			}
			if whereBM == nil && len(lazyProbes) == 0 {
				return true, nil
			}
			if rowVal, err = entryRow(key, rowKey); err != nil {
				return false, err
			}
		}
		if whereBM != nil {
			in, err := inWhere(rowVal)
			if err != nil || !in {
				return false, err
			}
		}
		if len(lazyProbes) == 0 {
			return true, nil
		}
		if entries != nil {
			if err := tx.RecordReadKey(src, rowKey); err != nil {
				return false, err
			}
		}
		values, _, err := t.DecodeRowWithID(rowKey, rowVal)
		if err != nil {
			return false, err
		}
		for _, p := range lazyProbes {
			ok, err := p.probeRowValues(tx, acct, values, nil)
			if err != nil || !ok {
				return false, err
			}
		}
		return true, nil
	}

	err := r.rangesOrder(t, acct, opts.Reverse, func(s keyspace.Span) error {
		if !opts.Reverse && clipLower != nil {
			if s.End != nil && bytes.Compare(s.End, clipLower) <= 0 {
				return nil
			}
			if bytes.Compare(s.Start, clipLower) < 0 {
				s.Start = clipLower
			}
		}
		if opts.Reverse && clipUpper != nil {
			if bytes.Compare(s.Start, clipUpper) >= 0 {
				return nil
			}
			if s.End == nil || bytes.Compare(s.End, clipUpper) > 0 {
				s.End = clipUpper
			}
		}
		if s.End != nil && bytes.Compare(s.Start, s.End) >= 0 {
			return nil
		}
		if spanCount++; spanCount > 1 {
			if err := acct.Pass(len(s.Start) + len(s.End)); err != nil {
				return err
			}
		}

		var (
			stopped        bool
			lastTouchedKey []byte
		)
		visit := func(key, value []byte) error {
			if mode == PageLookahead {
				if whereBM != nil || len(lazyProbes) > 0 || entries != nil && opts.NonNullKey {
					ok, err := lookaheadKeeps(key, value)
					if err != nil || !ok {
						return err
					}
				}
				res.HasMore = true
				lastTouchedKey = bytes.Clone(key)
				stopped = true
				return errPageStop
			}
			if entries == nil {
				entrySize := int64(len(key) + len(value))
				if scanLimit > 0 && scannedEntries > 0 && res.ScannedBytes+entrySize > scanLimit {
					res.HasMore = true
					res.CutOff = true
					stopped = true
					return errPageStop
				}
				scannedEntries++
				res.ScannedBytes += entrySize
				lastTouchedKey = bytes.Clone(key)
				if err := acct.Pass(int(entrySize)); err != nil {
					return err
				}
				if whereBM != nil {
					in, err := inWhere(value)
					if err != nil {
						return err
					}
					if !in {
						keyRow, err := t.rowDecoder().decodeKey(t.Def, key)
						if err != nil {
							return err
						}
						res.LastScannedRow = keyRow
						return nil
					}
				}
				values, rowID, err := t.DecodeRowWithID(key, value)
				if err != nil {
					return err
				}
				res.LastScannedRow = values
				for _, p := range lazyProbes {
					ok, err := p.probeRowValues(tx, acct, values, &res.ScannedBytes)
					if err != nil {
						return err
					}
					if !ok {
						return nil
					}
				}
				mode, err = fn(Row{Values: values, key: bytes.Clone(key), rowID: rowID}, int(entrySize))
				if err != nil {
					return err
				}
				if mode == PageStop {
					stopped = true
					return errPageStop
				}
				return nil
			}

			// An entry of a UNIQUE constraint.
			if scanLimit > 0 && scannedEntries > 0 && res.ScannedBytes+int64(len(key)) > scanLimit {
				res.HasMore = true
				res.CutOff = true
				stopped = true
				return errPageStop
			}
			rowKey, entryVals, err := entries.decodeEntry(key)
			if err != nil {
				return err
			}
			if opts.NonNullKey && slices.ContainsFunc(entryVals, tablekey.EntryValue.IsNull) {
				// The key of the entry tells that its row is not a row of
				// the scan, and the read of the range holds the key.
				scannedEntries++
				res.ScannedBytes += int64(len(key))
				lastTouchedKey = bytes.Clone(key)
				if err := acct.Pass(len(key)); err != nil {
					return err
				}
				passed = lastTouchedKey
				return nil
			}
			rowVal, err := entryRow(key, rowKey)
			if err != nil {
				return err
			}
			entrySize := int64(len(key) + len(rowKey) + len(rowVal))
			if scanLimit > 0 && scannedEntries > 0 && res.ScannedBytes+entrySize > scanLimit {
				res.HasMore = true
				res.CutOff = true
				stopped = true
				return errPageStop
			}
			scannedEntries++
			res.ScannedBytes += entrySize
			lastTouchedKey = bytes.Clone(key)
			if err := acct.Pass(int(entrySize)); err != nil {
				return err
			}
			if whereBM != nil {
				in, err := inWhere(rowVal)
				if err != nil {
					return err
				}
				if !in {
					// The read of the bitmaps of WHERE holds whether the
					// row is in it: the row is not a read of its own.
					passed = lastTouchedKey
					return nil
				}
			}
			if err := tx.RecordReadKey(src, rowKey); err != nil {
				return err
			}
			values, rowID, err := t.DecodeRowWithID(rowKey, rowVal)
			if err != nil {
				return err
			}
			cursor, err := entries.cursorValues(values, entryVals)
			if err != nil {
				return err
			}
			passed = nil
			if cursor != nil {
				res.LastScannedRow = cursor
			} else {
				res.LastScannedRow = values
			}
			for _, p := range lazyProbes {
				ok, err := p.probeRowValues(tx, acct, values, &res.ScannedBytes)
				if err != nil {
					return err
				}
				if !ok {
					return nil
				}
			}
			mode, err = fn(Row{Values: values, cursor: cursor, key: rowKey, rowID: rowID}, len(rowKey)+len(rowVal))
			if err != nil {
				return err
			}
			if mode == PageStop {
				stopped = true
				return errPageStop
			}
			return nil
		}

		var scanErr error
		if opts.Reverse {
			scanErr = tx.LookupRangeReverse(s.Start, s.End, visit)
		} else {
			scanErr = tx.LookupRange(s.Start, s.End, visit)
		}
		if scanErr != nil && !errors.Is(scanErr, errPageStop) {
			return scanErr
		}
		if !stopped {
			if err := tx.RecordReadRange(src, s.Start, s.End); err != nil {
				return err
			}
			return nil
		}
		if lastTouchedKey != nil {
			if !opts.Reverse {
				if err := tx.RecordReadRange(src, s.Start, keyAfter(lastTouchedKey)); err != nil {
					return err
				}
			} else {
				if err := tx.RecordReadRange(src, lastTouchedKey, s.End); err != nil {
					return err
				}
			}
		}
		return errPageStop
	})
	if err != nil && !errors.Is(err, errPageStop) {
		return PageScanResult{}, err
	}
	if res.CutOff && passed != nil {
		// The token of the cutoff holds the place of the row in each item
		// of ORDER BY, and items can follow the columns of the constraint.
		if res.LastScannedRow, err = passedRow(tx, acct, t, entries, src, passed); err != nil {
			return PageScanResult{}, err
		}
	}
	return res, nil
}

// passedRow returns the values of the row of the entry of e with the key
// key, which a scan passed over, with the values of the entry in the
// columns of the constraint, and records the read of the row under src.
func passedRow(tx ReverseTxn, acct *account.Statement, t Table, e *entryKeys, src catalog.ReadSource, key []byte) ([]types.Value, error) {
	rowKey, entryVals, err := e.decodeEntry(key)
	if err != nil {
		return nil, err
	}
	rowVal, found, err := tx.Lookup(rowKey)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("the entry %x of a UNIQUE constraint of the table %d has no row at %x", key, t.Def.ID, rowKey)
	}
	if err := acct.Pass(len(rowKey) + len(rowVal)); err != nil {
		return nil, err
	}
	if err := tx.RecordReadKey(src, rowKey); err != nil {
		return nil, err
	}
	values, _, err := t.DecodeRowWithID(rowKey, rowVal)
	if err != nil {
		return nil, err
	}
	cursor, err := e.cursorValues(values, entryVals)
	if cursor != nil || err != nil {
		return cursor, err
	}
	return values, nil
}
