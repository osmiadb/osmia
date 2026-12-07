package exec

import (
	"math"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A paginated SELECT of an Append-Only table whose ORDER BY is the column
// of TIME INDEX reads the rows in the order of their time index values and
// sequence numbers, the order of its completed ORDER BY, from the boundary
// of its page_token on: the scan starts after the time and the sequence
// number of the boundary, also among many rows of one time. It stops at the
// row after the page, so a page reads the row groups of its own rows and of
// one more row, whatever the number of the days and the depth of the page.
//
// The scan counts the bytes of each row after the boundary that the page
// evaluates, which are the bytes of the columns that the statement reads,
// and stops before a row that would take the count over the limit of a
// page, after the first row. It records the read of the range of the time
// index values from the boundary up to the time of the row after the page,
// of the last row that it counted, or of the end of the range: a row that
// another transaction appends at a later time does not conflict with the
// page.

// timePos is the place of a row of an Append-Only table in the order of
// its time index value and its sequence number.
type timePos struct {
	time int64
	seq  uint64
}

// before returns the place after which a scan gives the rows from the
// boundary p on, in the order of the scan, in reverse when reverse is true:
// p itself, or the place just before it when inclusive is true. ok is false
// when no place is before p, and the scan starts at the start of its range.
func (p timePos) before(inclusive, reverse bool) (timePos, bool) {
	switch {
	case !inclusive:
		return p, true
	case reverse && p.seq < math.MaxUint64:
		return timePos{time: p.time, seq: p.seq + 1}, true
	case reverse && p.time < math.MaxInt64:
		return timePos{time: p.time + 1}, true
	case !reverse && p.seq > 0:
		return timePos{time: p.time, seq: p.seq - 1}, true
	case !reverse && p.time > math.MinInt64:
		return timePos{time: p.time - 1, seq: math.MaxUint64}, true
	}
	return timePos{}, false
}

// runTimeKeyOrderPage runs the page of the paginated SELECT pp of an
// Append-Only table in the order of its TIME INDEX, with the decoded
// page_token tok when hasTok is true.
func (r *run) runTimeKeyOrderPage(pp *plan.PagePlan, hasTok bool, tok decodedPageToken, page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	s := pp.Scan
	scope := r.acct.Scope()
	defer scope.Release()
	ts, ok, err := r.timeScan(s, env, nil, func() *account.Statement { return scope })
	if err != nil {
		return 0, PageTokens{}, err
	}
	if !ok {
		return 0, emptyPageTokens(hasTok, tok, page.Fingerprint), nil
	}
	isPrev := hasTok && tok.isPrev
	reverse := (pp.KeyOrder == plan.ReverseKeyOrder) != isPrev
	ts.Reverse = reverse
	if hasTok {
		if tok.skipValue || len(tok.values) != 2 {
			return 0, PageTokens{}, invalidPageToken()
		}
		bound := timePos{time: tok.values[0].AsTimestamp().Micros(), seq: tok.values[1].AsUint64()}
		if reverse {
			ts.Hi = min(ts.Hi, bound.time)
		} else {
			ts.Lo = max(ts.Lo, bound.time)
		}
		if p, ok := bound.before(tok.inclusive, reverse); ok {
			ts.After, ts.AfterTime, ts.AfterSeq = true, p.time, p.seq
		}
	}
	limit := access.PageScanMaxBytes
	if page.ScanLimit > 0 {
		limit = page.ScanLimit
	}
	revScope := r.acct.Scope()
	defer revScope.Release()
	var (
		count, scanned   int64
		first, last, cut []types.Value
		hasMore, cutOff  bool
		reached          timePos
		reachedAny       bool
		revRows          [][]types.Value
		revSizes         []int
	)
	width := len(s.Table.Def.Columns)
	err = access.ScanTimeBatches(r.tx, s.Table.Table, ts, func(b *access.ColBatch) (bool, error) {
		for _, i := range b.Sel {
			p := timePos{time: b.Times[i], seq: b.Seqs[i]}
			if count == int64(page.Size) {
				hasMore, reached, reachedAny = true, p, true
				return false, nil
			}
			size := b.Bytes[i]
			row := append(b.Row(int(i), width), types.Uint64Value(p.seq))
			if reachedAny && scanned+int64(size) > limit {
				hasMore, cutOff = true, true
				return false, nil
			}
			scanned += int64(size)
			reached, reachedAny = p, true
			if err := r.acct.Pass(size); err != nil {
				return false, err
			}
			ok, err := holds(pp.Where, row, env)
			if err != nil {
				return false, err
			}
			if !ok {
				cut = row
				continue
			}
			orderVals, err := evalOrderValues(pp.Order, row, env)
			if err != nil {
				return false, err
			}
			proj, err := projectPageRow(pp, row, orderVals, env)
			if err != nil {
				return false, err
			}
			if isPrev {
				sz := access.CollectedRowSize(proj)
				if err := revScope.Hold(sz); err != nil {
					return false, err
				}
				revRows, revSizes = append(revRows, proj), append(revSizes, sz)
			} else if err := out.Row(proj); err != nil {
				return false, err
			}
			if count == 0 {
				first = orderVals
			}
			last, cut = orderVals, row
			count++
		}
		return true, nil
	})
	if err != nil {
		return 0, PageTokens{}, err
	}
	lo, hi := ts.Lo, ts.Hi
	if hasMore {
		if reverse {
			lo = reached.time
		} else {
			hi = reached.time
		}
	}
	if err := access.RecordTimeRead(r.tx, s.Table.Table, lo, hi, s); err != nil {
		return 0, PageTokens{}, err
	}
	for i := len(revRows) - 1; i >= 0; i-- {
		revScope.ReleaseBytes(revSizes[i])
		if err := out.Row(revRows[i]); err != nil {
			return 0, PageTokens{}, err
		}
	}
	// more is the token of the rows after the page in the order of the
	// scan, and back the token of the rows before it.
	var more, back string
	if hasMore {
		vals := last
		if cutOff {
			if vals, err = evalOrderValues(pp.Order, cut, env); err != nil {
				return 0, PageTokens{}, err
			}
		}
		more = encodePageToken(isPrev, false, page.Fingerprint, vals)
	}
	switch {
	case count > 0 && hasTok:
		back = encodePageToken(!isPrev, false, page.Fingerprint, first)
	case isPrev:
		back = emptyPageTokens(hasTok, tok, page.Fingerprint).Next
	case hasTok:
		back = emptyPageTokens(hasTok, tok, page.Fingerprint).Prev
	}
	if isPrev {
		return uint64(count), PageTokens{Next: back, Prev: more}, nil
	}
	return uint64(count), PageTokens{Next: more, Prev: back}, nil
}
