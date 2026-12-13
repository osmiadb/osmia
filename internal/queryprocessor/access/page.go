package access

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// PageScanMaxBytes is the per-page scanned-byte cutoff for key-ordered
// pagination (64 MiB). The first entry is read unconditionally; before each
// subsequent entry, if scanned bytes would exceed this limit, the scan stops
// without error and returns a continuation token.
const PageScanMaxBytes int64 = 64 << 20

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
	// Where optionally filters PrimaryKey scans by a 3-valued bitmap predicate.
	Where *BitmapExpr
	// LazyLinks optionally adds adaptive cross-link predicates evaluated
	// alongside Where (pull-back when |B_target| <= |B_local|, lazy memoized
	// probe otherwise).
	LazyLinks []AdaptiveLinkPred
	// ScanLimit overrides PageScanMaxBytes when positive; PageScanNoLimit
	// disables the scanned-byte cutoff.
	ScanLimit int64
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
	// before a cutoff (valid when CutOff is true).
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
// key prefix when all PK columns precede trailing index columns) for b.
func boundarySpan(t Table, k catalog.Key, b *PageBoundary) (keyspace.Span, error) {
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
	key, err := keyspace.UniqueEntryKey(uint64(t.Def.ID), uint64(k.ID), e.kt, entryVals, pkKeyVals)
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
		scanLimit = PageScanMaxBytes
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
				if entries == nil && (whereBM != nil || len(lazyProbes) > 0) {
					var rowID uint64
					if whereBM != nil {
						var err error
						rowID, _, err = decodeRowIDPrefix(t.Def.ID, value)
						if err != nil {
							return err
						}
						if !whereBM.Contains(rowID) {
							return nil
						}
					}
					if len(lazyProbes) > 0 {
						values, _, err := t.DecodeRowWithID(key, value)
						if err != nil {
							return err
						}
						for _, p := range lazyProbes {
							ok, err := p.probeRowValues(tx, acct, values, nil)
							if err != nil {
								return err
							}
							if !ok {
								return nil
							}
						}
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
					rowID, _, err := decodeRowIDPrefix(t.Def.ID, value)
					if err != nil {
						return err
					}
					if !whereBM.Contains(rowID) {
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

			// Secondary / unique / REF index entry.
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
			rowVal, found, err := tx.Lookup(rowKey)
			if err != nil {
				return err
			}
			if !found {
				return fmt.Errorf("the entry %x of the key %+v of the table %d has no row at %x", key, r.Key, t.Def.ID, rowKey)
			}
			entrySize := int64(len(key) + len(rowKey) + len(rowVal))
			if scanLimit > 0 && scannedEntries > 0 && res.ScannedBytes+entrySize > scanLimit {
				res.HasMore = true
				res.CutOff = true
				stopped = true
				return errPageStop
			}
			if err := tx.RecordReadKey(src, rowKey); err != nil {
				return err
			}
			scannedEntries++
			res.ScannedBytes += entrySize
			lastTouchedKey = bytes.Clone(key)
			if err := acct.Pass(int(entrySize)); err != nil {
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
			if cursor != nil {
				res.LastScannedRow = cursor
			} else {
				res.LastScannedRow = values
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
	return res, nil
}
