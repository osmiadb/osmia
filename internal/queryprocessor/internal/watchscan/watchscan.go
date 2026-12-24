// Package watchscan collects deduplicated read ranges and catalog reference
// keys over immutable snapshots for Watch registration, and resolves surviving
// SELECT privileges when binding fails with OBJECT_NOT_FOUND after an
// after_watermark catalog advance.
//
// # Invariants
//
//   - Recorder enforces MaxReadRecordBytes (256 KiB) across the combined
//     encoded sizes of LocalReads and SharedReads using account's read-size
//     functions, rejecting any growth past the limit with TX_TOO_LARGE
//     (limit = "watch_read_record") without mutating recorded state.
//   - When hasShared is true, table row-data keys (as classified by
//     keyroute.RowDataTable) whose table descriptor has Shared = true are
//     recorded in SharedReads and set ReadsShared; all other keys (including
//     catalog name and descriptor keys) are recorded in LocalReads.
//   - Point keys, ranges, and reverse bitmap reads are deduplicated per
//     shard partition; reverse bitmap unions are run-optimized and update the
//     byte count by the exact encoded delta.
//   - SurvivingSelectPrivileges tracks lexical WITH CTE scopes (including
//     their output column names), exposed columns and aliases of surviving
//     relations, unnest items, and system views, and 1-part SELECT aliases in
//     ORDER BY and ORDER BY SWITCH so shadowed names never fall through to
//     outer links. Dropped relations are opaque (their columns are unknown)
//     and shadow only their own qualifier or alias, failing closed for outer
//     links. Real catalog read errors are propagated.
package watchscan

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/keyroute"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// MaxReadRecordBytes is the maximum combined encoded size of a Watch read
// record across local and shared shard reads.
const MaxReadRecordBytes int64 = 256 << 10

// Record holds the immutable snapshot read record collected for one Watch.
type Record struct {
	LocalReads  []commitrequest.Range
	SharedReads []commitrequest.Range
	ReadsShared bool
	Bytes       int64
}

type readMapKey struct {
	shared bool
	key    string
}

type reverseEntry struct {
	shared bool
	idx    int
	size   int64
}

// Recorder satisfies source.OCCRecorder over an immutable snapshot for Watch,
// tracking deduplicated local and shared shard reads within MaxReadRecordBytes.
// It is not safe for concurrent use.
type Recorder struct {
	cat          catalog.Reader
	hasShared    bool
	sharedTables map[catalog.ObjectID]bool

	local  []commitrequest.Range
	shared []commitrequest.Range
	bytes  int64

	keys    map[readMapKey]struct{}
	spans   map[readMapKey]struct{}
	reverse map[readMapKey]reverseEntry
	buf     []byte
}

// NewRecorder returns a Recorder that classifies SHARED table reads against
// cat when hasShared is true. Pass hasShared = false when all reads live on
// one shard (for example, the Global Shard).
func NewRecorder(cat catalog.Reader, hasShared bool) *Recorder {
	return &Recorder{
		cat:       cat,
		hasShared: hasShared,
	}
}

// Bytes returns the current combined byte size of recorded reads.
func (r *Recorder) Bytes() int64 { return r.bytes }

// RemainingReadRecord returns the bytes by which the read record can still grow
// before hitting MaxReadRecordBytes.
func (r *Recorder) RemainingReadRecord() int64 {
	return max(0, MaxReadRecordBytes-r.bytes)
}

// Record returns the collected read ranges and byte count. The returned slices
// are cloned so callers cannot mutate the Recorder's slice headers.
func (r *Recorder) Record() Record {
	return Record{
		LocalReads:  slices.Clone(r.local),
		SharedReads: slices.Clone(r.shared),
		ReadsShared: len(r.shared) > 0,
		Bytes:       r.bytes,
	}
}

// RecordCatalogRefs seeds the point keys (name and descriptor) for refs into
// LocalReads, charging them against MaxReadRecordBytes.
func (r *Recorder) RecordCatalogRefs(refs []bind.CatalogRef) error {
	for _, ref := range refs {
		k := ref.Key()
		if len(k) == 0 {
			return dberr.Internal(errors.New("watchscan: cannot record zero catalog ref"))
		}
		if err := r.RecordReadKey(nil, k); err != nil {
			return err
		}
	}
	return nil
}

// RecordReadKey adds the deduplicated point read of key under its shard
// partition.
func (r *Recorder) RecordReadKey(_ catalog.ReadSource, key []byte) error {
	shared, err := r.isSharedKey(key)
	if err != nil {
		return err
	}
	if r.keys == nil {
		r.keys = map[readMapKey]struct{}{}
	}
	mk := readMapKey{shared: shared, key: string(key)}
	if _, ok := r.keys[mk]; ok {
		return nil
	}
	sz := account.KeyReadSize(key)
	if err := r.checkGrowth(sz); err != nil {
		return err
	}
	r.keys[mk] = struct{}{}
	r.bytes += sz
	buf := make([]byte, len(key)+1)
	copy(buf, key)
	rng := commitrequest.Range{Lower: buf[:len(key):len(key)], Upper: buf}
	r.appendRange(shared, rng)
	return nil
}

// RecordReadRange adds the deduplicated half-open range [lower, upper) under
// its shard partition.
func (r *Recorder) RecordReadRange(_ catalog.ReadSource, lower, upper []byte) error {
	shared, err := r.isSharedKey(lower)
	if err != nil {
		return err
	}
	if r.spans == nil {
		r.spans = map[readMapKey]struct{}{}
	}
	r.buf = spanKey(r.buf[:0], lower, upper)
	mk := readMapKey{shared: shared, key: string(r.buf)}
	if _, ok := r.spans[mk]; ok {
		return nil
	}
	sz := account.RangeReadSize(lower, upper)
	if err := r.checkGrowth(sz); err != nil {
		return err
	}
	r.spans[mk] = struct{}{}
	r.bytes += sz
	rng := commitrequest.Range{Lower: bytes.Clone(lower)}
	if upper != nil {
		rng.Upper = bytes.Clone(upper)
	}
	r.appendRange(shared, rng)
	return nil
}

// RecordReadReverseBitmap adds or merges the reverse bitmap read for the given
// table, index, tenant, and row IDs, charging the exact canonical encoding size
// delta against MaxReadRecordBytes.
func (r *Recorder) RecordReadReverseBitmap(_ catalog.ReadSource, tableID ids.ObjectID, indexID ids.IndexID, kt keyspace.Tenant, rows *bitmap.RoaringBitmap) error {
	if rows == nil || rows.IsEmpty() {
		return nil
	}
	prefix, err := tablekey.BitmapReversePrefix(tableID, indexID, kt)
	if err != nil {
		return err
	}
	shared, err := r.isSharedKey(prefix)
	if err != nil {
		return err
	}
	if r.reverse == nil {
		r.reverse = map[readMapKey]reverseEntry{}
	}
	mk := readMapKey{shared: shared, key: string(prefix)}
	if entry, ok := r.reverse[mk]; ok {
		dst := r.sliceFor(entry.shared)
		old := dst[entry.idx]
		merged := old.ReverseRows.Clone()
		merged.Or(rows)
		merged.RunOptimize()
		newSize := account.ReverseBitmapReadSize(old.ReversePrefix, merged.EncodedLen())
		delta := newSize - entry.size
		if delta > 0 {
			if err := r.checkGrowth(delta); err != nil {
				return err
			}
		}
		lo, _ := merged.Minimum()
		hi, _ := merged.Maximum()
		span := tablekey.BitmapReverseRowSpan(old.ReversePrefix, ids.RowID(lo), ids.RowID(hi))
		dst[entry.idx] = commitrequest.Range{
			Lower:         span.Start,
			Upper:         span.End,
			ReversePrefix: old.ReversePrefix,
			ReverseRows:   merged,
		}
		entry.size = newSize
		r.reverse[mk] = entry
		r.bytes += delta
		return nil
	}
	own := rows.Clone()
	own.RunOptimize()
	sz := account.ReverseBitmapReadSize(prefix, own.EncodedLen())
	if err := r.checkGrowth(sz); err != nil {
		return err
	}
	lo, _ := own.Minimum()
	hi, _ := own.Maximum()
	span := tablekey.BitmapReverseRowSpan(prefix, ids.RowID(lo), ids.RowID(hi))
	rng := commitrequest.Range{
		Lower:         span.Start,
		Upper:         span.End,
		ReversePrefix: bytes.Clone(prefix),
		ReverseRows:   own,
	}
	idx := r.appendRange(shared, rng)
	r.reverse[mk] = reverseEntry{shared: shared, idx: idx, size: sz}
	r.bytes += sz
	return nil
}

func (r *Recorder) checkGrowth(delta int64) error {
	if total := r.bytes + delta; total > MaxReadRecordBytes {
		return dberr.New(
			reasons.TxTooLarge,
			fmt.Sprintf("the record of the ranges that the watch read reaches %d bytes, over the limit of %d bytes", total, MaxReadRecordBytes),
			dberr.Field(reasons.MetadataLimit, "watch_read_record"),
		)
	}
	return nil
}

func (r *Recorder) sliceFor(shared bool) []commitrequest.Range {
	if shared {
		return r.shared
	}
	return r.local
}

func (r *Recorder) appendRange(shared bool, rng commitrequest.Range) int {
	if shared {
		idx := len(r.shared)
		r.shared = append(r.shared, rng)
		return idx
	}
	idx := len(r.local)
	r.local = append(r.local, rng)
	return idx
}

func (r *Recorder) isSharedKey(key []byte) (bool, error) {
	if !r.hasShared {
		return false, nil
	}
	tid, ok := keyroute.RowDataTable(key)
	if !ok || tid == 0 {
		return false, nil
	}
	if shared, ok := r.sharedTables[tid]; ok {
		return shared, nil
	}
	if r.cat == nil {
		return false, dberr.Internal(errors.New("watchscan: catalog reader is nil for shared table classification"))
	}
	d, found, err := r.cat.Descriptor(tid)
	if err != nil {
		return false, err
	}
	shared := false
	if found {
		if def, ok := d.(*catalog.Table); ok && def.Shared {
			shared = true
		}
	}
	if r.sharedTables == nil {
		r.sharedTables = map[catalog.ObjectID]bool{}
	}
	r.sharedTables[tid] = shared
	return shared, nil
}

func spanKey(dst, lower, upper []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(lower)))
	dst = append(dst, lower...)
	return append(dst, upper...)
}

// SurvivingSelectPrivileges walks stmt and collects deduplicated SELECT
// privilege requirements for every catalog object (and surviving LINK target)
// that still exists in cat. Unqualified references matching an in-scope WITH
// CTE name are skipped, and missing schemas, objects, or links are ignored.
// Catalog read errors are returned immediately.
func SurvivingSelectPrivileges(stmt *syntax.Query, cat catalog.Reader, tn tenant.Key) ([]authz.RequiredPrivilege, error) {
	if cat == nil {
		return nil, dberr.Internal(errors.New("watchscan: catalog reader is nil"))
	}
	if stmt == nil {
		return nil, nil
	}
	w := privilegeWalker{cat: cat, tn: tn}
	if _, err := w.walkQuery(stmt, nil, nil); err != nil {
		return nil, err
	}
	return bind.SortPrivileges(w.reqs), nil
}

// survivingRel holds the qualifier and exposed names of one FROM relation.
// A dropped relation is opaque (cols and links are nil) because its columns
// are unknown; it shadows only its own qualifier or alias and does not shadow
// unknown unqualified names, failing closed for surviving outer links.
type survivingRel struct {
	schema    string
	object    string
	alias     string
	hasAlias  bool
	nameIdent dberr.Ident
	cols      map[string]struct{}
	links     map[string]*catalog.Link
}

type survivingCTE struct {
	name string
	cols map[string]struct{}
}

type selectResult struct {
	rels         []survivingRel
	outCols      map[string]struct{}
	orderAliases map[string]struct{}
}

type privilegeWalker struct {
	cat  catalog.Reader
	tn   tenant.Key
	reqs []authz.RequiredPrivilege
}

func (w *privilegeWalker) walkQuery(q *syntax.Query, outerRels []survivingRel, outerCTEs []survivingCTE) (map[string]struct{}, error) {
	if q == nil {
		return nil, nil
	}
	ctes := slices.Clone(outerCTEs)
	for _, cte := range q.With {
		if cte == nil {
			continue
		}
		cols, err := w.walkQuery(cte.Query, outerRels, ctes)
		if err != nil {
			return nil, err
		}
		if cte.Name != nil {
			ctes = append(ctes, survivingCTE{name: cte.Name.Name, cols: cols})
		}
	}
	var outCols map[string]struct{}
	var orderRels []survivingRel
	var orderAliases map[string]struct{}
	for i, sel := range q.Selects {
		if sel == nil {
			continue
		}
		res, err := w.walkSelect(sel, outerRels, ctes)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			outCols = res.outCols
			if len(q.Selects) == 1 && !sel.Distinct {
				orderRels = res.rels
				orderAliases = res.orderAliases
			}
		}
	}
	for _, it := range q.OrderBy {
		if it != nil {
			if err := w.walkOrderExpr(it.Expr, orderRels, orderAliases, ctes); err != nil {
				return nil, err
			}
		}
	}
	if q.OrderSwitch != nil {
		for _, br := range q.OrderSwitch.Branches {
			if br == nil {
				continue
			}
			for _, it := range br.OrderBy {
				if it != nil {
					if err := w.walkOrderExpr(it.Expr, orderRels, orderAliases, ctes); err != nil {
						return nil, err
					}
				}
			}
		}
	}
	if err := w.walkExpr(q.Limit, orderRels, ctes); err != nil {
		return nil, err
	}
	return outCols, nil
}

func (w *privilegeWalker) walkOrderExpr(expr syntax.Expr, rels []survivingRel, aliases map[string]struct{}, ctes []survivingCTE) error {
	if ref, ok := expr.(*syntax.ColumnRef); ok && len(ref.Parts) == 1 {
		if _, shadowed := aliases[ref.Parts[0].Name]; shadowed {
			return nil
		}
	}
	return w.walkExpr(expr, rels, ctes)
}

func (w *privilegeWalker) walkSelect(sel *syntax.Select, outerRels []survivingRel, ctes []survivingCTE) (selectResult, error) {
	var localRels []survivingRel
	if sel.From != nil {
		rel, ok, err := w.walkTableRef(sel.From.First, outerRels, ctes)
		if err != nil {
			return selectResult{}, err
		}
		if ok {
			localRels = append(localRels, rel)
		}
		if sel.From.Unnest != nil {
			uRel, uOK, err := w.walkTableRef(sel.From.Unnest, slices.Concat(localRels, outerRels), ctes)
			if err != nil {
				return selectResult{}, err
			}
			if uOK {
				localRels = append(localRels, uRel)
			}
		}
	}
	rels := slices.Concat(localRels, outerRels)
	var outCols map[string]struct{}
	var orderAliases map[string]struct{}
	for _, it := range sel.Items {
		if it == nil {
			continue
		}
		if it.Star {
			for _, rel := range localRels {
				if it.Table != nil && !relMatchesQualifier(rel, it.Table) {
					continue
				}
				if len(rel.cols) > 0 {
					if outCols == nil {
						outCols = make(map[string]struct{}, len(rel.cols))
					}
					maps.Copy(outCols, rel.cols)
				}
			}
			continue
		}
		if it.Alias != nil {
			if orderAliases == nil {
				orderAliases = map[string]struct{}{}
			}
			orderAliases[it.Alias.Name] = struct{}{}
		}
		if name, ok := selectItemOutputName(it); ok {
			if outCols == nil {
				outCols = map[string]struct{}{}
			}
			outCols[name] = struct{}{}
		}
		if err := w.walkExpr(it.Expr, rels, ctes); err != nil {
			return selectResult{}, err
		}
	}
	if err := w.walkExpr(sel.Where, rels, ctes); err != nil {
		return selectResult{}, err
	}
	for _, g := range sel.GroupBy {
		if err := w.walkExpr(g, rels, ctes); err != nil {
			return selectResult{}, err
		}
	}
	if sel.Fill != nil {
		for _, expr := range []syntax.Expr{sel.Fill.From, sel.Fill.To, sel.Fill.Step, sel.Fill.TimeZone} {
			if err := w.walkExpr(expr, rels, ctes); err != nil {
				return selectResult{}, err
			}
		}
	}
	if err := w.walkExpr(sel.Having, rels, ctes); err != nil {
		return selectResult{}, err
	}
	return selectResult{rels: rels, outCols: outCols, orderAliases: orderAliases}, nil
}

func relMatchesQualifier(rel survivingRel, name *syntax.ObjectName) bool {
	if name == nil || name.Name == nil {
		return false
	}
	if name.Schema != nil {
		return !rel.hasAlias && rel.schema == name.Schema.Name && rel.object == name.Name.Name
	}
	if rel.hasAlias {
		return rel.alias == name.Name.Name
	}
	return rel.object == name.Name.Name
}

func selectItemOutputName(it *syntax.SelectItem) (string, bool) {
	if it.Alias != nil {
		return it.Alias.Name, true
	}
	switch e := it.Expr.(type) {
	case *syntax.ColumnRef:
		if len(e.Parts) > 0 && e.Parts[len(e.Parts)-1] != nil {
			return e.Parts[len(e.Parts)-1].Name, true
		}
	case *syntax.Fold:
		ref, ok := e.First.(*syntax.ColumnRef)
		if !ok || len(e.Steps) == 0 {
			return "", false
		}
		last := len(e.Steps) - 1
		for i := range last {
			if e.Steps[i].Op != syntax.OpField {
				return "", false
			}
		}
		switch e.Steps[last].Op {
		case syntax.OpField:
			if e.Steps[last].Name != nil {
				return e.Steps[last].Name.Name, true
			}
		case syntax.OpProject:
			if last == 0 {
				if len(ref.Parts) > 0 && ref.Parts[len(ref.Parts)-1] != nil {
					return ref.Parts[len(ref.Parts)-1].Name, true
				}
			} else if e.Steps[last-1].Name != nil {
				return e.Steps[last-1].Name.Name, true
			}
		case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
			syntax.OpEq, syntax.OpNe, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
			syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText, syntax.OpIndex:
			return "", false
		}
	}
	return "", false
}

type eventTableKind uint8

const (
	eventTableNone eventTableKind = iota
	eventTableScheduled
	eventTableDeadLetters
	eventTableUnsettled
	eventTableCompleted
)

type eventTableClassifier struct{}

func (eventTableClassifier) Unnest(functions.Signature) eventTableKind { return eventTableNone }
func (eventTableClassifier) ScheduledEvents(functions.Signature) eventTableKind {
	return eventTableScheduled
}
func (eventTableClassifier) DeadLetters(functions.Signature) eventTableKind {
	return eventTableDeadLetters
}
func (eventTableClassifier) UnsettledEvents(functions.Signature) eventTableKind {
	return eventTableUnsettled
}
func (eventTableClassifier) CompletedEvents(functions.Signature) eventTableKind {
	return eventTableCompleted
}

var eventTableKinds = functions.TableKernels[eventTableKind](eventTableClassifier{})

func eventTableKindOf(fn functions.Function) eventTableKind {
	for _, form := range fn.Forms() {
		for _, sig := range form.Signatures() {
			if k := eventTableKinds.Of(sig); k != eventTableNone {
				return k
			}
		}
	}
	return eventTableNone
}

func (w *privilegeWalker) walkTableRef(ref syntax.TableRef, rels []survivingRel, ctes []survivingCTE) (survivingRel, bool, error) {
	if ref == nil {
		return survivingRel{}, false, nil
	}
	switch r := ref.(type) {
	case *syntax.TableName:
		if r.Name == nil || r.Name.Name == nil {
			return survivingRel{}, false, nil
		}
		if r.Name.Schema == nil {
			for i := len(ctes) - 1; i >= 0; i-- {
				if ctes[i].name == r.Name.Name.Name {
					rel := opaqueRel(r.Name, r.Alias)
					rel.cols = ctes[i].cols
					return rel, true, nil
				}
			}
		}
		if r.Name.Schema != nil && r.Name.Schema.Name == catalog.SystemName {
			rel := opaqueRel(r.Name, r.Alias)
			if v, ok := systemviews.Lookup(r.Name.Name.Name); ok {
				vCols := v.Columns()
				if len(vCols) > 0 {
					rel.cols = make(map[string]struct{}, len(vCols))
					for _, c := range vCols {
						rel.cols[c.Name()] = struct{}{}
					}
				}
			}
			return rel, true, nil
		}
		rel, _, err := w.resolveObject(r.Name, r.Alias, eventTableNone, catalog.KindTable, catalog.KindStream, catalog.KindQueue, catalog.KindConsumer, catalog.KindSchedule)
		if err != nil {
			return survivingRel{}, false, err
		}
		return rel, true, nil
	case *syntax.TableFunc:
		var eventArg *syntax.ObjectName
		isUnnest := false
		if r.Name != nil {
			fn, ok := functions.Lookup(lowerASCII(r.Name.Name))
			if ok && fn.Kind() == functions.KindTable {
				if fn == functions.Unnest {
					isUnnest = true
				} else if len(r.Args) == 1 {
					if name, isObj := objectArgName(r.Args[0]); isObj {
						evKind := eventTableKindOf(fn)
						switch evKind {
						case eventTableScheduled:
							eventArg = name
							rel, found, err := w.resolveObject(name, r.Alias, evKind, catalog.KindStream, catalog.KindQueue)
							if err != nil {
								return survivingRel{}, false, err
							}
							if found {
								return rel, true, nil
							}
						case eventTableDeadLetters, eventTableUnsettled, eventTableCompleted:
							eventArg = name
							rel, found, err := w.resolveObject(name, r.Alias, evKind, catalog.KindConsumer, catalog.KindQueue, catalog.KindSchedule)
							if err != nil {
								return survivingRel{}, false, err
							}
							if found {
								return rel, true, nil
							}
						case eventTableNone:
						}
					}
				}
			}
		}
		if eventArg == nil {
			for _, arg := range r.Args {
				if err := w.walkExpr(arg, rels, ctes); err != nil {
					return survivingRel{}, false, err
				}
			}
		}
		rel, ok := opaqueTableFuncRel(r, eventArg, isUnnest)
		return rel, ok, nil
	}
	return survivingRel{}, false, nil
}

func opaqueRel(name *syntax.ObjectName, alias *syntax.Ident) survivingRel {
	if alias != nil {
		return survivingRel{alias: alias.Name, hasAlias: true}
	}
	if name == nil || name.Name == nil {
		return survivingRel{}
	}
	rel := survivingRel{object: name.Name.Name}
	if name.Schema != nil {
		rel.schema = name.Schema.Name
	}
	return rel
}

func opaqueTableFuncRel(r *syntax.TableFunc, eventArg *syntax.ObjectName, isUnnest bool) (survivingRel, bool) {
	if isUnnest {
		rel := survivingRel{hasAlias: true}
		if r.Alias != nil {
			rel.alias = r.Alias.Name
		} else {
			rel.alias = lowerASCII(r.Name.Name)
		}
		if len(r.Columns) > 0 {
			rel.cols = make(map[string]struct{}, len(r.Columns))
			for _, c := range r.Columns {
				if c != nil && c.Name != nil {
					rel.cols[c.Name.Name] = struct{}{}
				}
			}
		} else {
			rel.cols = map[string]struct{}{rel.alias: {}}
		}
		return rel, true
	}
	if r.Alias != nil {
		return survivingRel{alias: r.Alias.Name, hasAlias: true}, true
	}
	if eventArg != nil {
		return opaqueRel(eventArg, nil), true
	}
	if r.Name != nil {
		return survivingRel{alias: lowerASCII(r.Name.Name), hasAlias: true}, true
	}
	return survivingRel{}, false
}

func (w *privilegeWalker) resolveObject(name *syntax.ObjectName, alias *syntax.Ident, evKind eventTableKind, allowed ...catalog.ObjectKind) (survivingRel, bool, error) {
	nsName := catalog.PublicName
	nsID := catalog.PublicID
	if name.Schema != nil {
		nsName = name.Schema.Name
		if nsName == catalog.SystemName {
			return opaqueRel(name, alias), false, nil
		}
		nsTarget, found, err := w.cat.Name(catalog.NoNamespace, nsName)
		if err != nil {
			return survivingRel{}, false, err
		}
		if !found || nsTarget.Kind != catalog.KindNamespace {
			return opaqueRel(name, alias), false, nil
		}
		nsID = nsTarget.ID
	}
	target, found, err := w.cat.Name(nsID, name.Name.Name)
	if err != nil {
		return survivingRel{}, false, err
	}
	if !found || !slices.Contains(allowed, target.Kind) {
		return opaqueRel(name, alias), false, nil
	}
	w.recordSelect(target.Kind, nsName, name.Name.Name, opt.None[authz.LinkPath]())
	cols, links, err := w.loadRelSchema(target, evKind)
	if err != nil {
		return survivingRel{}, false, err
	}
	rel := survivingRel{
		schema:    nsName,
		object:    name.Name.Name,
		nameIdent: dberr.IdentOf(name.Name),
		cols:      cols,
		links:     links,
	}
	if alias != nil {
		rel.alias = alias.Name
		rel.hasAlias = true
		rel.nameIdent = dberr.IdentOf(alias)
	}
	return rel, true, nil
}

func (w *privilegeWalker) loadRelSchema(target catalog.NameTarget, evKind eventTableKind) (cols map[string]struct{}, links map[string]*catalog.Link, err error) {
	var sysCols []catalog.StreamColumn
	switch evKind {
	case eventTableScheduled:
		sysCols = catalog.ScheduledSystemColumns()
	case eventTableDeadLetters:
		sysCols = (catalog.DeadLetters{Kind: target.Kind}).DeadLetterColumns()
	case eventTableUnsettled:
		sysCols = (catalog.DeadLetters{Kind: target.Kind}).UnsettledColumns()
	case eventTableCompleted:
		sysCols = catalog.EventSystemColumns()
	case eventTableNone:
	}

	d, found, err := w.cat.Descriptor(target.ID)
	if err != nil {
		return nil, nil, err
	}
	var userCols []catalog.Column
	var list []catalog.Link
	if found {
		switch def := d.(type) {
		case *catalog.Table:
			userCols = def.Columns
			list = def.Links
		case *catalog.Stream:
			if sysCols == nil {
				sysCols = catalog.EventSystemColumns()
			}
			userCols = def.Schema.Columns
			list = def.Schema.Links
		case *catalog.Queue:
			if sysCols == nil {
				sysCols = catalog.EventSystemColumns()
			}
			userCols = def.Schema.Columns
			list = def.Schema.Links
		case *catalog.Consumer:
			if sysCols == nil {
				sysCols = catalog.EventSystemColumns()
			}
			st, ok, err := w.cat.Descriptor(def.Stream)
			if err != nil {
				return nil, nil, err
			}
			if ok {
				if s, isStream := st.(*catalog.Stream); isStream {
					userCols = s.Schema.Columns
					list = s.Schema.Links
				}
			}
		case *catalog.Schedule:
			if sysCols == nil {
				sysCols = catalog.EventSystemColumns()
			}
			if ev := def.Events(); ev != nil {
				userCols = ev.Columns
				list = ev.Links
			}
		}
	}
	if n := len(sysCols) + len(userCols); n > 0 {
		cols = make(map[string]struct{}, n)
		for _, c := range sysCols {
			cols[c.Name] = struct{}{}
		}
		for _, c := range userCols {
			cols[c.Name] = struct{}{}
		}
	}
	if len(list) > 0 {
		links = make(map[string]*catalog.Link, len(list))
		for i := range list {
			links[list[i].Name] = &list[i]
		}
	}
	return cols, links, nil
}

func (w *privilegeWalker) walkExpr(expr syntax.Expr, rels []survivingRel, ctes []survivingCTE) error {
	if expr == nil {
		return nil
	}
	var walkErr error
	syntax.Walk(expr, func(n syntax.Node) syntax.WalkAction {
		if walkErr != nil {
			return syntax.WalkStop
		}
		switch x := n.(type) {
		case *syntax.Query:
			_, walkErr = w.walkQuery(x, rels, ctes)
			return syntax.WalkSkip
		case *syntax.Fold:
			if ref, ok := x.First.(*syntax.ColumnRef); ok {
				cur, prefix, active, err := w.startLinkFromRef(ref.Parts, rels)
				if err != nil {
					walkErr = err
					return syntax.WalkStop
				}
				for _, st := range x.Steps {
					switch st.Op {
					case syntax.OpField:
						if active && st.Name != nil {
							cur, prefix, active, err = w.stepLink(cur, prefix, st.Name)
							if err != nil {
								walkErr = err
								return syntax.WalkStop
							}
						}
					case syntax.OpProject:
						if active {
							if err := w.walkProject(cur, prefix, st.Project); err != nil {
								walkErr = err
								return syntax.WalkStop
							}
						}
						active = false
					case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
						syntax.OpEq, syntax.OpNe, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
						syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText, syntax.OpIndex:
						if err := w.walkExpr(st.Y, rels, ctes); err != nil {
							walkErr = err
							return syntax.WalkStop
						}
						active = false
					}
				}
				return syntax.WalkSkip
			}
			return syntax.WalkContinue
		case *syntax.ColumnRef:
			if _, _, _, err := w.startLinkFromRef(x.Parts, rels); err != nil {
				walkErr = err
				return syntax.WalkStop
			}
			return syntax.WalkSkip
		}
		return syntax.WalkContinue
	})
	return walkErr
}

func (w *privilegeWalker) startLinkFromRef(parts []*syntax.Ident, rels []survivingRel) (*catalog.Table, []dberr.Ident, bool, error) {
	if len(parts) == 0 || len(rels) == 0 {
		return nil, nil, false, nil
	}
	for _, rel := range rels {
		idx := -1
		var prefix []dberr.Ident
		switch {
		case rel.hasAlias && len(parts) > 1 && parts[0].Name == rel.alias:
			idx = 1
			prefix = []dberr.Ident{dberr.IdentOf(parts[0])}
		case !rel.hasAlias && len(parts) > 2 && parts[0].Name == rel.schema && parts[1].Name == rel.object:
			idx = 2
			prefix = []dberr.Ident{dberr.IdentOf(parts[0]), dberr.IdentOf(parts[1])}
		case !rel.hasAlias && len(parts) > 1 && parts[0].Name == rel.object:
			idx = 1
			prefix = []dberr.Ident{dberr.IdentOf(parts[0])}
		case len(parts) >= 1:
			if _, ok := rel.links[parts[0].Name]; ok {
				idx = 0
				if rel.nameIdent != (dberr.Ident{}) {
					prefix = []dberr.Ident{rel.nameIdent}
				}
			} else if _, ok := rel.cols[parts[0].Name]; ok {
				// Stop at the first relation exposing parts[0] as a column or
				// output name so neither 1-part nor multi-part refs fall
				// through to an outer link with the same name.
				return nil, nil, false, nil
			}
		}
		if idx < 0 || idx >= len(parts) {
			continue
		}
		lnk, ok := rel.links[parts[idx].Name]
		if !ok {
			return nil, nil, false, nil
		}
		cur, nextPrefix, active, err := w.followLink(lnk, prefix, parts[idx])
		if err != nil || !active {
			return nil, nil, false, err
		}
		for _, seg := range parts[idx+1:] {
			cur, nextPrefix, active, err = w.stepLink(cur, nextPrefix, seg)
			if err != nil || !active {
				return nil, nil, false, err
			}
		}
		return cur, nextPrefix, true, nil
	}
	return nil, nil, false, nil
}

func (w *privilegeWalker) stepLink(cur *catalog.Table, prefix []dberr.Ident, seg *syntax.Ident) (*catalog.Table, []dberr.Ident, bool, error) {
	if cur == nil || seg == nil {
		return nil, nil, false, nil
	}
	lnk, ok := cur.LinkByName(seg.Name)
	if !ok {
		return nil, nil, false, nil
	}
	return w.followLink(&lnk, prefix, seg)
}

func (w *privilegeWalker) followLink(lnk *catalog.Link, prefix []dberr.Ident, seg *syntax.Ident) (*catalog.Table, []dberr.Ident, bool, error) {
	d, found, err := w.cat.Descriptor(lnk.TargetTable)
	if err != nil {
		return nil, nil, false, err
	}
	if !found {
		return nil, nil, false, nil
	}
	target, ok := d.(*catalog.Table)
	if !ok || target == nil {
		return nil, nil, false, nil
	}
	nextPrefix := append(slices.Clip(prefix), dberr.IdentOf(seg))
	var lp opt.Val[authz.LinkPath]
	if path, perr := authz.NewLinkPath(nextPrefix...); perr == nil {
		lp = opt.Some(path)
	}
	w.recordSelect(catalog.KindTable, lnk.TargetSchema, lnk.TargetName, lp)
	return target, nextPrefix, true, nil
}

func (w *privilegeWalker) walkProject(cur *catalog.Table, prefix []dberr.Ident, items []*syntax.ProjectItem) error {
	for _, it := range items {
		if it == nil {
			continue
		}
		nextCur, nextPrefix := cur, prefix
		active := true
		for _, part := range it.Parts {
			var err error
			nextCur, nextPrefix, active, err = w.stepLink(nextCur, nextPrefix, part)
			if err != nil {
				return err
			}
			if !active {
				break
			}
		}
		if active && len(it.Items) > 0 {
			if err := w.walkProject(nextCur, nextPrefix, it.Items); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *privilegeWalker) recordSelect(kind catalog.ObjectKind, schema, name string, linkPath opt.Val[authz.LinkPath]) {
	req, ok := bind.SelectPrivilege(kind, schema, name, linkPath)
	if !ok {
		return
	}
	if _, hasTenant := w.tn.Get(); hasTenant {
		req.Tenant = opt.Some(w.tn)
	}
	w.reqs = append(w.reqs, req)
}

func objectArgName(arg syntax.Expr) (*syntax.ObjectName, bool) {
	ref, ok := arg.(*syntax.ColumnRef)
	if !ok || len(ref.Parts) == 0 || len(ref.Parts) > 2 {
		return nil, false
	}
	if len(ref.Parts) == 2 {
		return syntax.QualifiedObjectName(ref.Parts[0], ref.Parts[1]), true
	}
	return syntax.UnqualifiedObjectName(ref.Parts[0]), true
}

func lowerASCII(s string) string {
	for i := range len(s) {
		if c := s[i]; 'A' <= c && c <= 'Z' {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if 'A' <= b[j] && b[j] <= 'Z' {
					b[j] += 'a' - 'A'
				}
			}
			return string(b)
		}
	}
	return s
}
