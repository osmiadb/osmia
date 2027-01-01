package access

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/cells"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/trackedbm"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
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

// pageScanLimitMode selects the per-page scanned-byte cutoff policy.
type pageScanLimitMode uint8

const (
	// pageScanLimitDefault applies the default per-page cutoff (64 MiB in
	// production builds).
	pageScanLimitDefault pageScanLimitMode = iota
	// pageScanLimitNone disables the per-page scanned-byte cutoff.
	pageScanLimitNone
	// pageScanLimitBytes applies an explicit positive byte cutoff.
	pageScanLimitBytes
)

// PageScanLimit configures the per-page scanned-byte cutoff without magic
// numeric sentinels. Its zero value applies the default per-page cutoff, so
// omitting it never disables the byte cutoff guard.
//
// # Invariants
//   - pageScanLimitDefault and pageScanLimitNone carry no byte value.
//   - pageScanLimitBytes carries a positive byte value validated by BytesPageScanLimit.
type PageScanLimit struct {
	mode  pageScanLimitMode
	bytes opt.Val[int64]
}

// DefaultPageScanLimit returns the default per-page scanned-byte cutoff policy.
func DefaultPageScanLimit() PageScanLimit {
	return PageScanLimit{mode: pageScanLimitDefault}
}

// UnlimitedPageScan returns a policy that disables the per-page scanned-byte
// cutoff.
func UnlimitedPageScan() PageScanLimit {
	return PageScanLimit{mode: pageScanLimitNone}
}

// BytesPageScanLimit returns a policy with an explicit positive byte cutoff n.
// It returns an error when n <= 0.
func BytesPageScanLimit(n int64) (PageScanLimit, error) {
	if n <= 0 {
		return PageScanLimit{}, fmt.Errorf("page scan limit bytes must be positive, got %d", n)
	}
	return PageScanLimit{mode: pageScanLimitBytes, bytes: opt.Some(n)}, nil
}

// IsUnlimited reports whether l disables the per-page scanned-byte cutoff.
func (l PageScanLimit) IsUnlimited() bool {
	return l.mode == pageScanLimitNone
}

// resolve returns the effective byte cutoff, or None when unlimited. Because
// PageScanLimit fields are unexported and BytesPageScanLimit validates n > 0
// at construction, every constructible PageScanLimit is valid.
func (l PageScanLimit) resolve() opt.Val[int64] {
	switch l.mode {
	case pageScanLimitDefault:
		return opt.Some(pageScanLimit())
	case pageScanLimitNone:
		return opt.None[int64]()
	case pageScanLimitBytes:
		return l.bytes
	}
	return opt.Some(pageScanLimit())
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

// pageInternalOpts carries internal fast-path state passed by sibling access
// functions without widening PageScanOptions. When whereBM is non-nil, the
// caller retains ownership of its bitmap and must pass no lazy links.
type pageInternalOpts struct {
	// clipLower raises the inclusive lower KV bound of a forward scan.
	clipLower opt.Val[[]byte]
	whereBM   *trackedbm.Bitmap
}

// ScanPage performs a key-ordered paginated scan over the spans of sel in t.
// It clips spans against opts.Boundary, skips non-overlapping spans without
// scanning or recording them, enforces the per-page scanned-byte cutoff
// (reading the first entry unconditionally), supports 1-entry raw lookahead
// excluded from the byte cutoff, and records only the touched half-open KV
// range and fetched base row point reads in tx under src.
func ScanPage(tx source.ScanSource, acct *account.Statement, t codec.Table, sel Selection, need codec.Need, src catalog.ReadSource, opts PageScanOptions, fn func(row codec.Row, size int) (PageAction, error)) (PageScanResult, error) {
	return scanPage(tx, acct, t, sel, need, src, opts, pageInternalOpts{}, anyPageSink{fn: fn})
}

func scanPage(tx source.ScanSource, acct *account.Statement, t codec.Table, sel Selection, need codec.Need, src catalog.ReadSource, opts PageScanOptions, internal pageInternalOpts, out pageRowSink) (PageScanResult, error) {
	key := sel.selectionKey()
	limitBytes, hasLimit := opts.ScanLimit.resolve().Get()
	var clipLower, clipUpper []byte
	if opts.Boundary != nil {
		bSpan, err := boundarySpan(t, key, opts.Boundary)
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

	if lower, ok := internal.clipLower.Get(); ok && !opts.Reverse {
		if clipLower == nil || bytes.Compare(lower, clipLower) > 0 {
			clipLower = lower
		}
	}

	var entries *codec.EntryKeys
	if key.Kind() != catalog.PrimaryKeyKind {
		var err error
		entries, err = t.EntryKeysOf(key)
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
	defer func() {
		acct.AddScanBytes(uint64(res.ScannedBytes))
	}()
	if internal.whereBM != nil && len(opts.LazyLinks) > 0 {
		return res, fmt.Errorf("scan page on table %d: precomputed whereBM cannot be combined with lazy links", t.Def.ID)
	}
	if internal.whereBM != nil {
		whereBM = internal.whereBM
	} else if opts.Where != nil || len(opts.LazyLinks) > 0 {
		adaptScope := acct.Scope()
		defer adaptScope.Release()
		if !catalog.HasPublicBitmapIndexes(t.Def) {
			probes, empty, err := prepareNoBitmapLazyProbes(tx, acct, adaptScope, opts.LazyLinks, &res.ScannedBytes)
			if err != nil {
				return res, err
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
			st, err := prepareAdaptiveLinks(tx, acct, adaptScope, t, opts.Where, opts.LazyLinks, &res.ScannedBytes)
			if err != nil {
				return res, err
			}
			defer st.release()
			if st.empty {
				return res, nil
			}
			if st.localBM != nil {
				whereBM = st.localBM
			}
			lazyProbes = st.probes
		}
	}

	// Build each Need once per scan instead of per row.
	rowNeed := probeNeed(len(t.Def.Columns), need, lazyProbes)
	var (
		lookaheadNeed codec.Need
		entryRowNeed  codec.Need
	)
	if len(lazyProbes) > 0 {
		lookaheadNeed = probesOnlyNeed(len(t.Def.Columns), lazyProbes)
	}
	if entries != nil {
		entryRowNeed = entryNeed(len(t.Def.Columns), need, entries, lazyProbes)
	}
	reader := cells.New(tx, acct)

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
			return nil, fmt.Errorf("the entry %x of the key %+v of the table %d has no row at %x", key, sel.selectionKey(), t.Def.ID, rowKey)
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
		row, err := reader.DecodeRead(t, rowKey, rowVal, lookaheadNeed)
		if err != nil {
			return false, err
		}
		for _, p := range lazyProbes {
			ok, err := p.probeRowValues(tx, acct, row.Values, nil)
			if err != nil || !ok {
				return false, err
			}
		}
		return true, nil
	}

	err := sel.spansOrder(t, acct, opts.Reverse, func(s keyspace.Span) error {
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
				entrySize := rowvalue.CountedSize(key, value)
				if hasLimit && scannedEntries > 0 && res.ScannedBytes+entrySize > limitBytes {
					res.HasMore = true
					res.CutOff = true
					return errPageStop
				}
				scannedEntries++
				res.ScannedBytes += entrySize
				cs.Touch(key)
				if err := acct.Pass(len(key) + len(value)); err != nil {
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
				var err error
				mode, err = decodeSendPage(out, reader, t, bytes.Clone(key), value, rowNeed, int(entrySize), func(values []types.Value) ([]types.Value, bool, error) {
					res.LastScannedRow = values
					for _, p := range lazyProbes {
						ok, perr := p.probeRowValues(tx, acct, values, &res.ScannedBytes)
						if perr != nil {
							return nil, false, perr
						}
						if !ok {
							return nil, false, nil
						}
					}
					return nil, true, nil
				})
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
			rowSize := rowvalue.CountedSize(rowKey, rowVal)
			entrySize := int64(len(key)) + rowSize
			if hasLimit && scannedEntries > 0 && res.ScannedBytes+entrySize > limitBytes {
				res.HasMore = true
				res.CutOff = true
				return errPageStop
			}
			scannedEntries++
			res.ScannedBytes += entrySize
			cs.Touch(key)
			if err := acct.Pass(len(key) + len(rowKey) + len(rowVal)); err != nil {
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
			mode, err = decodeSendPage(out, reader, t, rowKey, rowVal, entryRowNeed, int(rowSize), func(values []types.Value) ([]types.Value, bool, error) {
				cursor, cerr := entries.CursorValues(values, entryVals)
				if cerr != nil {
					return nil, false, cerr
				}
				passed = nil
				if cursor != nil {
					res.LastScannedRow = cursor
				} else {
					res.LastScannedRow = values
				}
				for _, p := range lazyProbes {
					ok, perr := p.probeRowValues(tx, acct, values, &res.ScannedBytes)
					if perr != nil {
						return nil, false, perr
					}
					if !ok {
						return nil, false, nil
					}
				}
				return cursor, true, nil
			})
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
		return res, err
	}
	if res.CutOff && passed != nil {
		// The token of the cutoff holds the place of the row in each item
		// of ORDER BY, and items can follow the columns of the constraint.
		if res.LastScannedRow, err = passedRow(tx, acct, t, entries, src, passed, entryRowNeed); err != nil {
			return res, err
		}
	}
	return res, nil
}

// passedRow returns the values of the row of the entry of e with the key
// key, which a scan passed over, with the values of the entry in the
// columns of the constraint, and records the read of the row under src.
func passedRow(tx source.ScanSource, acct *account.Statement, t codec.Table, e *codec.EntryKeys, src catalog.ReadSource, key []byte, need codec.Need) ([]types.Value, error) {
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
	row, err := cells.New(tx, acct).DecodeRead(t, rowKey, rowVal, need)
	if err != nil {
		return nil, err
	}
	cursor, err := e.CursorValues(row.Values, entryVals)
	if cursor != nil || err != nil {
		return cursor, err
	}
	return row.Values, nil
}
