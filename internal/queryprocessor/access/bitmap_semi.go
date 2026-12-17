package access

import (
	"errors"
	"hash/maphash"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A semi-join of a scan is a condition of the top-level AND of the scan that
// holds for a row when the rows of another table, the inner rows, have a key
// that the row gives. The executor gives it as a SemiJoinDriver, which runs
// the queries of the inner rows; this package chooses how the scan reads
// them, from the number of the candidates of the scan, as it chooses between
// the two ways of a condition across a link.
//
//   - Pullback reads the keys of every inner row once, records that read,
//     and narrows the candidates of the scan to the rows of those keys.
//   - Lazy-probe reads no inner row before the scan. The scan reads its
//     candidates in its own order, and the condition of each row that the
//     statement evaluates reads the inner rows of its key alone, and records
//     only that read. A scan that stops early, as at LIMIT, reads no more
//     inner rows, and a write to an inner key that no row probed does not
//     conflict with the transaction.
//
// The scan reads the smaller side first, as for a condition across a link:
// PullUpTo counts the inner keys up to the number of the candidates that
// the other conditions of the scan leave, at most semiPullMaxKeys, or up to
// SemiNoLocalPullLimit when the scan does not know that number, and the keys
// hold at most SemiPullMaxBytes. It reads them through LookupRange, which
// records no read: a count that passes the limit then leaves no read of the
// inner rows in the transaction, and the scan probes lazily. Within the
// limit, Pullback reads them again and records the read once. So the scan
// reads the keys of the larger side at most once for each key of the
// smaller, and the read set of either way is one that EXPLAIN lists.
//
// A Lazy-probe keeps what each probe found in a SemiJoinMemo of a fixed
// size, which the account counts once, so that a scan whose many rows have
// one key probes it once, and the memo never fails a statement that probes
// without it.

// SemiNoLocalPullLimit is the most inner keys that a scan pulls back when
// it does not know the number of its candidates, as
// crossLinkNoLocalPullLimit is for a link, and semiPullMaxKeys the most
// that it pulls back for any number of candidates.
const (
	SemiNoLocalPullLimit = crossLinkNoLocalPullLimit
	semiPullMaxKeys      = 1 << 16
)

// SemiPullMaxBytes is the most working memory that the inner keys of a
// Pullback hold: PullUpTo finds more keys than its limit when they hold
// more. It bounds what a Pullback adds to the working memory of a
// statement, which would otherwise probe lazily with a memo of a fixed
// size.
const SemiPullMaxBytes = 8 << 20

// SemiJoinDriver is a semi-join of a scan, as the executor runs it.
type SemiJoinDriver interface {
	// PullUpTo reads the inner keys through LookupRange, and reports whether
	// there are at most limit of them, which hold at most SemiPullMaxBytes
	// of working memory. It records no read.
	PullUpTo(limit uint64) (bool, error)
	// Pullback reads the inner keys, records the read, and makes the
	// condition hold by them. It returns the leaf that narrows the rows of
	// the scan to the rows of those keys, or nil when the scan does not
	// narrow by them.
	Pullback() (*BitmapExpr, error)
	// Lazy makes the condition read the inner rows of the key of each row
	// that the statement evaluates it on.
	Lazy() error
}

// ChooseSemiJoin chooses how a scan reads the inner rows of the semi-join
// d, and makes d read them so: local is the number of the candidates that
// the other conditions of the scan leave, when known is true. pulled is
// true when the scan pulls back, and leaf is then the leaf of Pullback.
func ChooseSemiJoin(d SemiJoinDriver, local uint64, known bool) (leaf *BitmapExpr, pulled bool, err error) {
	limit := SemiNoLocalPullLimit
	if known {
		if local == 0 {
			return nil, false, d.Lazy()
		}
		limit = min(local, semiPullMaxKeys)
	}
	within, err := d.PullUpTo(limit)
	if err != nil {
		return nil, false, err
	}
	if !within {
		return nil, false, d.Lazy()
	}
	leaf, err = d.Pullback()
	return leaf, err == nil, err
}

// evalSemi evaluates the TRUE rows of the semi-join e in the AND with the
// rows local of the other conditions of the scan, or of the semi-join alone
// for a nil local, whose candidates are the live rows, which it counts up
// to SemiNoLocalPullLimit + 1. A Lazy-probe narrows nothing: the rows are
// local, or every live row.
func (ev *bitmapEvaluator) evalSemi(e *BitmapExpr, local *trackedBitmap) (*trackedBitmap, error) {
	var n uint64
	known := true
	if local != nil {
		n = local.bm.Cardinality()
	} else {
		var err error
		if n, err = ev.countLiveRowsUpTo(SemiNoLocalPullLimit + 1); err != nil {
			return nil, err
		}
		known = n <= SemiNoLocalPullLimit
	}
	leaf, pulled, err := ChooseSemiJoin(e.Semi, n, known)
	if err != nil {
		return nil, err
	}
	if !pulled || leaf == nil {
		if local != nil {
			return local, nil
		}
		live, err := ev.getLiveRows(e.Source)
		if err != nil {
			return nil, err
		}
		return live.cloneInto(ev.scope)
	}
	next, err := ev.eval(leaf, true, false)
	if err != nil {
		return nil, err
	}
	if local == nil {
		return next.trueBM, nil
	}
	local.bm.And(next.trueBM.bm)
	next.trueBM.release()
	return local, local.sync()
}

// errCounted stops a count of countLiveRowsUpTo at its limit.
var errCounted = errors.New("the count reached its limit")

// countLiveRowsUpTo returns the number of the live rows of the table of ev,
// up to limit, which it counts through LookupRange: the count records no
// read.
func (ev *bitmapEvaluator) countLiveRowsUpTo(limit uint64) (uint64, error) {
	span, err := keyspace.RowIdMapSpan(uint64(ev.t.Def.ID), ev.kt.Scope())
	if err != nil {
		return 0, err
	}
	var n uint64
	err = ev.tx.LookupRange(span.Start, span.End, func(key, value []byte) error {
		if err := ev.acct.Pass(len(key) + len(value)); err != nil {
			return err
		}
		if n++; n >= limit {
			return errCounted
		}
		return nil
	})
	if err != nil && !errors.Is(err, errCounted) {
		return 0, err
	}
	return n, nil
}

// evalAndSemis evaluates the TRUE rows of the AND of children, which holds
// semi-joins: the other children first, and then each semi-join with the
// rows that they leave. A semi-join is only in the top-level AND, which
// gives no FALSE rows.
func (ev *bitmapEvaluator) evalAndSemis(children []*BitmapExpr) (bitmapEvalPair, error) {
	var semis, rest []*BitmapExpr
	for _, ch := range children {
		if ch.Kind == scanplan.BitmapSemiJoin {
			semis = append(semis, ch)
		} else {
			rest = append(rest, ch)
		}
	}
	var local *trackedBitmap
	switch len(rest) {
	case 0:
	case 1:
		pair, err := ev.eval(rest[0], true, false)
		if err != nil {
			return bitmapEvalPair{}, err
		}
		local = pair.trueBM
	default:
		pair, err := ev.evalAnd(rest, true, false)
		if err != nil {
			return bitmapEvalPair{}, err
		}
		local = pair.trueBM
	}
	for _, s := range semis {
		next, err := ev.evalSemi(s, local)
		if err != nil {
			local.release()
			return bitmapEvalPair{}, err
		}
		local = next
	}
	return bitmapEvalPair{trueBM: local}, nil
}

// semiMemoKeyBytes is the most bytes of the working memory of the values of
// a key that a SemiJoinMemo keeps.
const semiMemoKeyBytes = 256

// semiMemoSeed is the seed of the hashes of the keys of each SemiJoinMemo.
// A hash only finds the entries to compare, so the seed changes no result.
var semiMemoSeed = maphash.MakeSeed()

// SemiJoinMemo is what the probes of a Lazy-probe found: whether the inner
// rows have each key that a probe read. It keeps at most
// SmallCandidateLimit keys of at most semiMemoKeyBytes each, and charges
// the account once, at its making, for that many: a later key is probed
// again at each row, so the memo never grows.
type SemiJoinMemo struct {
	byHash map[uint64][]semiMemoEntry
	n      int
}

// semiMemoEntry is a key of a SemiJoinMemo, and whether its probe found an
// inner row.
type semiMemoEntry struct {
	key   []types.Value
	found bool
}

// NewSemiJoinMemo returns an empty memo, and holds its fixed size in acct.
func NewSemiJoinMemo(acct *account.Statement) (*SemiJoinMemo, error) {
	if err := acct.Hold(int(SmallCandidateLimit()) * (account.HashEntryOverhead + semiMemoKeyBytes)); err != nil {
		return nil, err
	}
	return &SemiJoinMemo{byHash: map[uint64][]semiMemoEntry{}}, nil
}

// semiMemoHash returns the hash of the key key.
func semiMemoHash(key []types.Value) uint64 {
	var h maphash.Hash
	h.SetSeed(semiMemoSeed)
	for _, v := range key {
		types.WriteHash(&h, v)
	}
	return h.Sum64()
}

// Get returns what the probe of the key key found, and ok false when the
// memo does not have the key.
func (m *SemiJoinMemo) Get(key []types.Value) (found, ok bool) {
	for _, e := range m.byHash[semiMemoHash(key)] {
		if identicalKeys(e.key, key) {
			return e.found, true
		}
	}
	return false, false
}

// Put keeps what the probe of the key key found, when the memo has room
// for it.
func (m *SemiJoinMemo) Put(key []types.Value, found bool) {
	if m.n >= int(SmallCandidateLimit()) || account.ValuesMemorySize(key) > semiMemoKeyBytes {
		return
	}
	h := semiMemoHash(key)
	m.byHash[h] = append(m.byHash[h], semiMemoEntry{key: key, found: found})
	m.n++
}

// identicalKeys reports whether the keys a and b have identical values.
func identicalKeys(a, b []types.Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !types.Identical(a[i], b[i]) {
			return false
		}
	}
	return true
}
