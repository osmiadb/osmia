package access

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/trackedbm"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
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

// PageScanLimitMode selects the per-page scanned-byte cutoff policy.
type PageScanLimitMode uint8

const (
	// PageScanLimitDefault applies the default per-page cutoff (64 MiB in
	// production builds).
	PageScanLimitDefault PageScanLimitMode = iota
	// PageScanLimitNone disables the per-page scanned-byte cutoff.
	PageScanLimitNone
	// PageScanLimitBytes applies an explicit positive byte cutoff.
	PageScanLimitBytes
)

// PageScanLimit configures the per-page scanned-byte cutoff without magic
// numeric sentinels. Its zero value applies PageScanLimitDefault, so omitting
// it never disables the byte cutoff guard.
//
// # Invariants
//   - PageScanLimitDefault and PageScanLimitNone carry no byte value.
//   - PageScanLimitBytes carries a positive byte value.
type PageScanLimit struct {
	mode  PageScanLimitMode
	bytes opt.Val[int64]
}

// DefaultPageScanLimit returns the default per-page scanned-byte cutoff policy.
func DefaultPageScanLimit() PageScanLimit {
	return PageScanLimit{mode: PageScanLimitDefault}
}

// UnlimitedPageScan returns a policy that disables the per-page scanned-byte
// cutoff.
func UnlimitedPageScan() PageScanLimit {
	return PageScanLimit{mode: PageScanLimitNone}
}

// BytesPageScanLimit returns a policy with an explicit byte cutoff n. Scan
// callers reject n <= 0.
func BytesPageScanLimit(n int64) PageScanLimit {
	return PageScanLimit{mode: PageScanLimitBytes, bytes: opt.Some(n)}
}

// IsUnlimited reports whether l disables the per-page scanned-byte cutoff.
func (l PageScanLimit) IsUnlimited() bool {
	return l.mode == PageScanLimitNone
}

// resolve validates l and returns the effective byte cutoff, or None when
// unlimited.
func (l PageScanLimit) resolve() (opt.Val[int64], error) {
	switch l.mode {
	case PageScanLimitDefault:
		if l.bytes.IsSome() {
			return opt.None[int64](), fmt.Errorf("default page scan limit must not carry a byte value")
		}
		return opt.Some(pageScanLimit()), nil
	case PageScanLimitNone:
		if l.bytes.IsSome() {
			return opt.None[int64](), fmt.Errorf("unlimited page scan limit must not carry a byte value")
		}
		return opt.None[int64](), nil
	case PageScanLimitBytes:
		n, ok := l.bytes.Get()
		if !ok || n <= 0 {
			return opt.None[int64](), fmt.Errorf("page scan limit bytes must be positive, got %d", n)
		}
		return opt.Some(n), nil
	default:
		return opt.None[int64](), fmt.Errorf("invalid page scan limit mode %d", l.mode)
	}
}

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
	Where BitmapPredicate
	// LazyLinks optionally adds adaptive cross-link predicates evaluated
	// alongside Where (pull-back when |B_target| <= |B_local|, lazy memoized
	// probe otherwise).
	LazyLinks []AdaptiveLinkPred
	// ScanLimit selects the per-page scanned-byte cutoff policy. Its zero
	// value applies PageScanMaxBytes (or the test-only small cutoff).
	ScanLimit PageScanLimit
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

func invalidPageBoundary() error {
	return dberr.New(reasons.InvalidValue, "the page_token is not valid")
}

// boundarySpan computes the KV span [Start, End) covering the exact key (or
// key prefix when all PK columns precede trailing index columns) for b. A
// scan of one tenant reads one value of the tenant column, which b can
// leave out.
func boundarySpan(t codec.Table, k catalog.Key, b *PageBoundary) (keyspace.Span, error) {
	if t.Def.HasTenant() && !t.EveryTenant() {
		pos, found := t.Def.ColumnIndex(t.Def.TenantColumn)
		if found && !b.HasCol[pos] {
			v, err := tenantValue(t)
			if err != nil {
				return keyspace.Span{}, err
			}
			b = &PageBoundary{ColValues: slices.Clone(b.ColValues), HasCol: slices.Clone(b.HasCol), Inclusive: b.Inclusive}
			b.ColValues[pos], b.HasCol[pos] = v, true
		}
	}
	if k.Kind() == catalog.PrimaryKeyKind {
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
		return keyspace.Span{Start: key, End: codec.KeyAfter(key)}, nil
	}

	e, err := t.EntryKeysOf(k)
	if err != nil {
		return keyspace.Span{}, err
	}
	allCols := true
	prefixLen := 0
	for i := range e.Len() {
		if !b.HasCol[e.Column(i).Pos] {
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
			covered[e.Column(i).Pos] = true
		}
		for _, id := range t.Def.PrimaryKey.Columns {
			pos, found := t.Def.ColumnIndex(id)
			if !found || !covered[pos] {
				return keyspace.Span{}, invalidPageBoundary()
			}
		}
		colVals := make([]types.Value, prefixLen)
		for i := range prefixLen {
			v := b.ColValues[e.Column(i).Pos]
			if !v.IsNull() && !keyHolds(e.Column(i).Typ, v) {
				return keyspace.Span{}, invalidPageBoundary()
			}
			colVals[i] = v
		}
		sp, err := e.Span(colVals)
		if err != nil {
			return keyspace.Span{}, invalidPageBoundary()
		}
		return sp, nil
	}

	colVals := make([]types.Value, e.Len())
	for i := range e.Len() {
		c := e.Column(i)
		v := b.ColValues[c.Pos]
		if !v.IsNull() && !keyHolds(c.Typ, v) {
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
	entryVals, err := e.Values(colVals)
	if err != nil {
		return keyspace.Span{}, invalidPageBoundary()
	}
	pkKeyVals, err := codec.KeyValues(t.Def, pkVals)
	if err != nil {
		return keyspace.Span{}, invalidPageBoundary()
	}
	cid, ok := k.Unique()
	if !ok {
		return keyspace.Span{}, invalidPageBoundary()
	}
	key, err := tablekey.UniqueEntryKey(t.Def.ID, cid, e.Tenant(), entryVals, pkKeyVals)
	if err != nil {
		return keyspace.Span{}, invalidPageBoundary()
	}
	return keyspace.Span{Start: key, End: codec.KeyAfter(key)}, nil
}

// ScanPage performs a key-ordered paginated scan over the spans of r in t.
// It clips spans against opts.Boundary, skips non-overlapping spans without
// scanning or recording them, enforces the per-page scanned-byte cutoff
// (reading the first entry unconditionally), supports 1-entry raw lookahead
// excluded from the byte cutoff, and records only the touched half-open KV
// range and fetched base row point reads in tx under src.
func ScanPage(tx source.ScanSource, acct *account.Statement, t codec.Table, r Range, src catalog.ReadSource, opts PageScanOptions, fn func(row codec.Row, size int) (PageAction, error)) (PageScanResult, error) {
	scanLimit, err := opts.ScanLimit.resolve()
	if err != nil {
		return PageScanResult{}, err
	}
	limitBytes, hasLimit := scanLimit.Get()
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

	var entries *codec.EntryKeys
	if r.Key.Kind() != catalog.PrimaryKeyKind {
		var err error
		entries, err = t.EntryKeysOf(r.Key)
		if err != nil {
			return PageScanResult{}, err
		}
	}

	var (
		res            PageScanResult
		mode           = PageContinue
		scannedEntries int
		spanCount      int
		whereBM        *trackedbm.Bitmap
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
				whereBM = st.localBM
			}
			lazyProbes = st.probes
		}
	}

	// inWhere reports whether the row with the value rowVal is in whereBM.
	inWhere := func(rowVal []byte) (bool, error) {
		rowID, _, err := codec.DecodeRowIDPrefix(t.Def.ID, rowVal)
		if err != nil {
			return false, err
		}
		return whereBM.Contains(uint64(rowID)), nil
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
			if rowKey, entryVals, err = entries.DecodeEntry(key); err != nil {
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

	err = r.rangesOrder(t, acct, opts.Reverse, func(s keyspace.Span) error {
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

		cs := NewClippedScan(tx, src, s, opts.Reverse)
		visit := func(key, value []byte) error {
			if mode == PageLookahead {
				if whereBM != nil || len(lazyProbes) > 0 || entries != nil && opts.NonNullKey {
					ok, err := lookaheadKeeps(key, value)
					if err != nil || !ok {
						return err
					}
				}
				res.HasMore = true
				cs.Touch(key)
				return errPageStop
			}
			if entries == nil {
				entrySize := int64(len(key) + len(value))
				if hasLimit && scannedEntries > 0 && res.ScannedBytes+entrySize > limitBytes {
					res.HasMore = true
					res.CutOff = true
					return errPageStop
				}
				scannedEntries++
				res.ScannedBytes += entrySize
				cs.Touch(key)
				if err := acct.Pass(int(entrySize)); err != nil {
					return err
				}
				if whereBM != nil {
					in, err := inWhere(value)
					if err != nil {
						return err
					}
					if !in {
						keyRow, err := t.DecodeKey(key)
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
				mode, err = fn(codec.NewRow(values, bytes.Clone(key), rowID, false, nil), int(entrySize))
				if err != nil {
					return err
				}
				if mode == PageStop {
					return errPageStop
				}
				return nil
			}

			// An entry of a UNIQUE constraint.
			if hasLimit && scannedEntries > 0 && res.ScannedBytes+int64(len(key)) > limitBytes {
				res.HasMore = true
				res.CutOff = true
				return errPageStop
			}
			rowKey, entryVals, err := entries.DecodeEntry(key)
			if err != nil {
				return err
			}
			if opts.NonNullKey && slices.ContainsFunc(entryVals, tablekey.EntryValue.IsNull) {
				// The key of the entry tells that its row is not a row of
				// the scan, and the read of the range holds the key.
				scannedEntries++
				res.ScannedBytes += int64(len(key))
				cs.Touch(key)
				if err := acct.Pass(len(key)); err != nil {
					return err
				}
				passed = bytes.Clone(key)
				return nil
			}
			rowVal, err := entryRow(key, rowKey)
			if err != nil {
				return err
			}
			entrySize := int64(len(key) + len(rowKey) + len(rowVal))
			if hasLimit && scannedEntries > 0 && res.ScannedBytes+entrySize > limitBytes {
				res.HasMore = true
				res.CutOff = true
				return errPageStop
			}
			scannedEntries++
			res.ScannedBytes += entrySize
			cs.Touch(key)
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
					passed = bytes.Clone(key)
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
			cursor, err := entries.CursorValues(values, entryVals)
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
			mode, err = fn(codec.NewRow(values, rowKey, rowID, false, cursor), len(rowKey)+len(rowVal))
			if err != nil {
				return err
			}
			if mode == PageStop {
				return errPageStop
			}
			return nil
		}

		stopped, scanErr := cs.Run(visit)
		if scanErr != nil {
			return scanErr
		}
		if stopped {
			return errPageStop
		}
		return nil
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
func passedRow(tx source.ScanSource, acct *account.Statement, t codec.Table, e *codec.EntryKeys, src catalog.ReadSource, key []byte) ([]types.Value, error) {
	rowKey, entryVals, err := e.DecodeEntry(key)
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
	cursor, err := e.CursorValues(values, entryVals)
	if cursor != nil || err != nil {
		return cursor, err
	}
	return values, nil
}
