package stepbind

import (
	"encoding/binary"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

type projectionKind uint8

const (
	projSingleColumn projectionKind = iota + 1
	projRowSetColumns
)

// Projection selects either a single column from a 1-row step result or one or
// more columns across all 0..N rows of an earlier step result.
type Projection struct {
	kind projectionKind
	col  string
	cols []string
}

// SingleColumn returns a Projection binding one column from a step that returns
// exactly one row.
func SingleColumn(name string) Projection {
	return Projection{kind: projSingleColumn, col: name}
}

// RowSetColumns returns a Projection binding one or more columns across all
// 0..N rows of an earlier step. It copies names so callers cannot mutate the
// Projection.
func RowSetColumns(names []string) Projection {
	return Projection{kind: projRowSetColumns, cols: slices.Clone(names)}
}

// ProjectionCases holds one handler for each Projection variant.
//
//exhaustruct:enforce
type ProjectionCases[R any] struct {
	SingleColumn  func(name string) R
	RowSetColumns func(names []string) R
}

// Match runs the handler in c matching the variant of p. RowSetColumns receives
// a copy of the column names slice.
func (p Projection) Match[R any](c ProjectionCases[R]) R {
	switch p.kind {
	case projSingleColumn:
		return c.SingleColumn(p.col)
	case projRowSetColumns:
		return c.RowSetColumns(slices.Clone(p.cols))
	}
	// Precondition: only SingleColumn and RowSetColumns construct valid
	// Projection values; validateRef rejects the zero value before Match runs.
	panic(fmt.Sprintf("stepbind: invalid Projection kind %d", p.kind))
}

// Ref names a 0-based earlier step and the Projection taken from its result.
type Ref struct {
	Step       int
	Projection Projection
}

// ProjectionShape distinguishes the materialized shape of a cached projection
// so flat Array(T) values and 1-field wrapped Array(Struct(T)) values never
// collide in the cache.
type ProjectionShape uint8

const (
	ShapeFlatArray ProjectionShape = iota + 1
	ShapeWrapped1
	ShapeStructArray
)

type nameKey struct {
	step  int
	names string
}

type cacheKey struct {
	step       int
	shape      ProjectionShape
	colIndices string
}

type cacheEntry struct {
	val  types.Value
	size int
}

// Resolver caches reusable row-set projections across the steps of a single
// execution attempt and releases them as soon as their last consumer finishes
// resolving.
type Resolver struct {
	remaining map[nameKey]int
	cache     map[cacheKey]cacheEntry
	byName    map[nameKey][]cacheKey
	hits      int
	misses    int
	skips     int
	releases  int
}

// New builds a Resolver for one attempt from the step_params maps of all steps
// in execution order. Single-use projections are never inserted into the cache.
func New(stepParams []map[string]Ref) *Resolver {
	var remaining map[nameKey]int
	for stepIdx, refs := range stepParams {
		for _, ref := range refs {
			if ref.Step < 0 || ref.Step >= stepIdx {
				continue
			}
			if ref.Projection.kind != projRowSetColumns || len(ref.Projection.cols) == 0 {
				continue
			}
			nk := makeNameKey(ref.Step, ref.Projection.cols)
			if remaining == nil {
				remaining = make(map[nameKey]int)
			}
			remaining[nk]++
		}
	}
	return &Resolver{remaining: remaining}
}

// CachedEntries returns the number of projections currently retained in cache.
func (r *Resolver) CachedEntries() int { return len(r.cache) }

// Hits returns the number of projection resolutions served from cache.
func (r *Resolver) Hits() int { return r.hits }

// Misses returns the number of cacheable projection resolutions materialized.
func (r *Resolver) Misses() int { return r.misses }

// Skips returns the number of single-use row-set projections that bypassed cache.
func (r *Resolver) Skips() int { return r.skips }

// Releases returns the number of cached entries evicted upon last consumption.
func (r *Resolver) Releases() int { return r.releases }

// Resolve validates stepParams for stepIndex against explicitParams, table,
// optionals, and earlier step results, accounts projected values against acct,
// and returns the merged parameter map for statement execution. When stepParams
// is empty it returns explicitParams unchanged without allocating.
func (r *Resolver) Resolve(
	stepIndex int,
	explicitParams map[string]bind.ParamSlot,
	stepParams map[string]Ref,
	results []exec.Result,
	table bind.ParamTable,
	optionals []bind.OptionalItem,
	acct *account.Statement,
) (map[string]bind.ParamSlot, error) {
	if len(stepParams) == 0 {
		return explicitParams, nil
	}
	byName := make(map[string]int, len(table))
	for id, e := range table {
		byName[e.Name] = id
	}
	sortedKeys := slices.Sorted(maps.Keys(stepParams))
	boundIDs := make(map[int]struct{}, len(sortedKeys))
	for i, key := range sortedKeys {
		if err := types.CheckName("parameter", key); err != nil {
			return nil, InvalidParamName(key, i)
		}
		if _, dup := explicitParams[key]; dup {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) also appears in params; send each parameter in one of params and step_params", i, len(key)))
		}
		ref := stepParams[key]
		if err := validateRef(ref, stepIndex, i, len(key)); err != nil {
			return nil, err
		}
		id, ok := byName[key]
		if !ok {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) names an unknown parameter that the statement does not have", i, len(key)))
		}
		boundIDs[id] = struct{}{}
	}
	for _, it := range optionals {
		if it.Switch || len(it.Controls) == 0 {
			continue
		}
		if allBound(it.Controls, boundIDs) {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the OPTIONAL item at offset %d has every controlling parameter bound by step_params, so it can never be omitted; pass those parameters in params or remove OPTIONAL", it.Pos))
		}
	}
	if acct == nil {
		return nil, dberr.Internal(fmt.Errorf("stepbind: nil statement account at step %d", stepIndex))
	}
	// Pass 1: validate source availability, columns, deferred markers, and
	// static types/shapes for every key before any runtime row-count, NULL,
	// memory, or cache mutation runs.
	plans := make([]bindPlan, len(sortedKeys))
	for i, key := range sortedKeys {
		entry := table[byName[key]]
		ref := stepParams[key]
		if ref.Step >= len(results) {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the parameter $%s references step %d, whose result is unavailable at step %d", entry.Ident, ref.Step, stepIndex))
		}
		p, err := planOne(ref, entry, results[ref.Step])
		if err != nil {
			return nil, err
		}
		plans[i] = p
	}
	// Pass 2: execute runtime cardinality checks, flat-array NULL scans,
	// memory accounting, and cache lookup/eviction for all validated plans.
	merged := make(map[string]bind.ParamSlot, len(explicitParams)+len(sortedKeys))
	maps.Copy(merged, explicitParams)
	for i, key := range sortedKeys {
		slot, err := plans[i].execute(r, acct)
		if err != nil {
			return nil, err
		}
		merged[key] = slot
	}
	return merged, nil
}

func allBound(controls []int, bound map[int]struct{}) bool {
	for _, id := range controls {
		if _, ok := bound[id]; !ok {
			return false
		}
	}
	return true
}

func validateRef(ref Ref, stepIndex, sortedIdx, keyLen int) error {
	if ref.Step < 0 || ref.Step >= stepIndex {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) references step %d, which is not before step %d", sortedIdx, keyLen, ref.Step, stepIndex))
	}
	switch ref.Projection.kind {
	case projSingleColumn:
		if ref.Projection.col == "" {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) has an empty column name", sortedIdx, keyLen))
		}
		return nil
	case projRowSetColumns:
		names := ref.Projection.cols
		if len(names) == 0 {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) has no columns; provide at least one column name", sortedIdx, keyLen))
		}
		seen := make(map[string]int, len(names))
		for pos, name := range names {
			if name == "" {
				return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) has an empty column name at position %d", sortedIdx, keyLen, pos+1))
			}
			if prev, dup := seen[name]; dup {
				return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) repeats the column (%d bytes) at positions %d and %d", sortedIdx, keyLen, len(name), prev+1, pos+1))
			}
			seen[name] = pos
		}
		return nil
	default:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) has no projection; set column or columns", sortedIdx, keyLen))
	}
}

type bindPlan interface {
	execute(r *Resolver, acct *account.Statement) (bind.ParamSlot, error)
}

func planOne(ref Ref, entry bind.ParamEntry, src exec.Result) (bindPlan, error) {
	if len(src.Columns) == 0 {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the parameter $%s references step %d, which produces no columns", entry.Ident, ref.Step))
	}
	switch ref.Projection.kind {
	case projSingleColumn:
		return planSingle(ref.Step, ref.Projection.col, entry, src)
	case projRowSetColumns:
		return planRowSet(ref.Step, ref.Projection.cols, entry, src)
	default:
		return nil, dberr.Internal(fmt.Errorf("stepbind: invalid projection kind %d", ref.Projection.kind))
	}
}

func resolveColumn(step int, name string, pos int, entry bind.ParamEntry, src exec.Result) (int, error) {
	var matched opt.Val[int]
	for i, col := range src.Columns {
		if col.Name != name {
			continue
		}
		if matched.IsSome() {
			return 0, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the parameter $%s references an ambiguous duplicate column (%d bytes) at position %d of step %d", entry.Ident, len(name), pos+1, step))
		}
		matched = opt.Some(i)
	}
	idx, ok := matched.Get()
	if !ok {
		return 0, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the parameter $%s references an unknown column (%d bytes) at position %d of step %d", entry.Ident, len(name), pos+1, step))
	}
	if src.IsDeferred(idx) {
		return 0, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the parameter $%s cannot bind commit-time deferred column %d of step %d", entry.Ident, idx+1, step))
	}
	return idx, nil
}

type singlePlan struct {
	step   int
	colIdx int
	entry  bind.ParamEntry
	src    exec.Result
}

func planSingle(step int, colName string, entry bind.ParamEntry, src exec.Result) (bindPlan, error) {
	colIdx, err := resolveColumn(step, colName, 0, entry, src)
	if err != nil {
		return nil, err
	}
	srcType := src.Columns[colIdx].Type
	// Pass NonNull so Nullable(T) source columns remain valid for non-exact
	// SQL slots and exact non-null CAST($p AS T) slots fail with TYPE_MISMATCH
	// only when the runtime cell is NULL.
	if !entry.AcceptsType(srcType.NonNull()) {
		return nil, typeMismatch(entry, dberr.Sprintf("the parameter $%s expects type %s, and column %d of step %d has type %s", entry.Ident, dberr.IdentOf(entry.Type), colIdx+1, step, dberr.IdentOf(srcType)))
	}
	return singlePlan{step: step, colIdx: colIdx, entry: entry, src: src}, nil
}

func (p singlePlan) execute(_ *Resolver, acct *account.Statement) (bind.ParamSlot, error) {
	if len(p.src.Rows) != 1 {
		return bind.ParamSlot{}, dberr.NewMsg(reasons.InvalidState, dberr.Sprintf("the parameter $%s requires step %d to return 1 row, got %d", p.entry.Ident, p.step, len(p.src.Rows)))
	}
	row := p.src.Rows[0]
	if p.colIdx >= len(row) {
		return bind.ParamSlot{}, dberr.Internal(fmt.Errorf("stepbind: step %d row 0 missing column index %d", p.step, p.colIdx))
	}
	cell := row[p.colIdx]
	if err := acct.Hold(account.ValueMemorySize(cell)); err != nil {
		return bind.ParamSlot{}, err
	}
	if cell.IsNull() {
		return bind.ParamSlot{State: bind.ParamNull}, nil
	}
	return bind.ParamSlot{State: bind.ParamValue, Value: cell}, nil
}

type rowSetPlan struct {
	step       int
	names      []string
	colIndices []int
	entry      bind.ParamEntry
	elem       types.Type
	shape      ProjectionShape
	src        exec.Result
}

func planRowSet(step int, names []string, entry bind.ParamEntry, src exec.Result) (bindPlan, error) {
	colIndices := make([]int, len(names))
	for pos, name := range names {
		idx, err := resolveColumn(step, name, pos, entry, src)
		if err != nil {
			return nil, err
		}
		colIndices[pos] = idx
	}
	dstArr := entry.Type.NonNull()
	if dstArr.Kind() != types.Array {
		return nil, typeMismatch(entry, dberr.Sprintf("the parameter $%s expects type %s, and a columns step binding produces an Array", entry.Ident, dberr.IdentOf(entry.Type)))
	}
	elem := dstArr.Elem()
	shape, err := checkRowSetShape(step, colIndices, src.Columns, elem, entry)
	if err != nil {
		return nil, err
	}
	return rowSetPlan{step: step, names: names, colIndices: colIndices, entry: entry, elem: elem, shape: shape, src: src}, nil
}

func (p rowSetPlan) execute(r *Resolver, acct *account.Statement) (bind.ParamSlot, error) {
	nk := makeNameKey(p.step, p.names)
	ck := cacheKey{step: p.step, shape: p.shape, colIndices: encodeIndices(p.colIndices)}
	rem := r.consumeRef(nk)

	if ce, hit := r.cache[ck]; hit {
		r.hits++
		if err := acct.Hold(ce.size); err != nil {
			return bind.ParamSlot{}, err
		}
		if rem == 0 {
			r.releaseName(nk)
		}
		return bind.ParamSlot{State: bind.ParamValue, Value: ce.val}, nil
	}

	var (
		val  types.Value
		size int
		err  error
	)
	if p.shape == ShapeFlatArray {
		val, size, err = buildFlatArray(p.step, p.colIndices[0], p.entry, p.elem, p.src, acct)
	} else {
		val, size, err = buildStructArray(p.step, p.colIndices, p.src, acct)
	}
	if err != nil {
		return bind.ParamSlot{}, err
	}

	if rem > 0 {
		r.misses++
		if r.cache == nil {
			r.cache = make(map[cacheKey]cacheEntry)
			r.byName = make(map[nameKey][]cacheKey)
		}
		r.cache[ck] = cacheEntry{val: val, size: size}
		r.byName[nk] = append(r.byName[nk], ck)
	} else {
		r.skips++
		r.releaseName(nk)
	}
	return bind.ParamSlot{State: bind.ParamValue, Value: val}, nil
}

func checkRowSetShape(step int, colIndices []int, cols []exec.Column, elem types.Type, entry bind.ParamEntry) (ProjectionShape, error) {
	if len(colIndices) >= 2 {
		if elem.Kind() != types.Struct || len(elem.Fields()) != len(colIndices) {
			return 0, typeMismatch(entry, dberr.Sprintf("the parameter $%s expects Array element type %s, and binding %d columns requires a Struct with %d fields", entry.Ident, dberr.IdentOf(elem), len(colIndices), len(colIndices)))
		}
		fields := elem.Fields()
		for j, colIdx := range colIndices {
			srcType := cols[colIdx].Type
			if !(bind.ParamSpec{Type: fields[j].Type}).AcceptsType(srcType) {
				return 0, typeMismatch(entry, dberr.Sprintf("the parameter $%s field %d expects type %s, and column %d of step %d has type %s", entry.Ident, j+1, dberr.IdentOf(fields[j].Type), colIdx+1, step, dberr.IdentOf(srcType)))
			}
		}
		return ShapeStructArray, nil
	}
	colIdx := colIndices[0]
	srcType := cols[colIdx].Type
	// Check flat Array(T) match before 1-field Struct wrapping so a Struct
	// column feeding Array(Struct) stays unwrapped. Static nullability of
	// srcType is deferred to runtime cell inspection for FlatArray.
	if srcType.NonNull().Equal(elem) {
		return ShapeFlatArray, nil
	}
	if elem.Kind() == types.Struct && len(elem.Fields()) == 1 {
		dstField := elem.Fields()[0].Type
		if (bind.ParamSpec{Type: dstField}).AcceptsType(srcType) {
			return ShapeWrapped1, nil
		}
		return 0, typeMismatch(entry, dberr.Sprintf("the parameter $%s field 1 expects type %s, and column %d of step %d has type %s", entry.Ident, dberr.IdentOf(dstField), colIdx+1, step, dberr.IdentOf(srcType)))
	}
	return 0, typeMismatch(entry, dberr.Sprintf("the parameter $%s expects Array element type %s, and column %d of step %d has type %s", entry.Ident, dberr.IdentOf(elem), colIdx+1, step, dberr.IdentOf(srcType)))
}

func buildFlatArray(step, colIdx int, entry bind.ParamEntry, elem types.Type, src exec.Result, acct *account.Statement) (types.Value, int, error) {
	total := int64(account.ValueSlotBytes)
	avail := acct.Available()
	if total > avail {
		return types.Value{}, 0, acct.Hold(account.ValueSlotBytes)
	}
	for rowIdx, row := range src.Rows {
		if colIdx >= len(row) {
			return types.Value{}, 0, dberr.Internal(fmt.Errorf("stepbind: step %d row %d missing column index %d", step, rowIdx, colIdx))
		}
		cell := row[colIdx]
		if cell.IsNull() {
			row := opt.None[int]()
			if entry.RowIndexed {
				row = opt.Some(rowIdx)
			}
			return types.Value{}, 0, typeMismatchAt(entry, row, dberr.Sprintf("the parameter $%s binds a NULL value from step %d column %d into non-null Array element type %s", entry.Ident, step, colIdx+1, dberr.IdentOf(elem)))
		}
		sz := account.ValueMemorySize(cell)
		if err := acct.Pass(sz); err != nil {
			return types.Value{}, 0, err
		}
		if sz < 0 || int64(sz) > avail-total {
			return types.Value{}, 0, acct.Hold(overLimitSize(total, sz))
		}
		total += int64(sz)
	}
	if total > account.MemoryMax {
		return types.Value{}, 0, acct.Hold(account.MemoryMax + 1)
	}
	holdSize := int(total)
	if err := acct.Hold(holdSize); err != nil {
		return types.Value{}, 0, err
	}
	if len(src.Rows) == 0 {
		return types.ArrayValue(nil), holdSize, nil
	}
	elems := make([]types.Value, len(src.Rows))
	for rowIdx, row := range src.Rows {
		elems[rowIdx] = row[colIdx]
	}
	return types.ArrayValue(elems), holdSize, nil
}

func buildStructArray(step int, colIndices []int, src exec.Result, acct *account.Statement) (types.Value, int, error) {
	total := int64(account.ValueSlotBytes)
	avail := acct.Available()
	if total > avail {
		return types.Value{}, 0, acct.Hold(account.ValueSlotBytes)
	}
	for rowIdx, row := range src.Rows {
		rowSz := int64(account.ValueSlotBytes)
		if rowSz > avail-total {
			return types.Value{}, 0, acct.Hold(overLimitSize(total, int(rowSz)))
		}
		for _, colIdx := range colIndices {
			if colIdx >= len(row) {
				return types.Value{}, 0, dberr.Internal(fmt.Errorf("stepbind: step %d row %d missing column index %d", step, rowIdx, colIdx))
			}
			cellSz := account.ValueMemorySize(row[colIdx])
			if cellSz < 0 || int64(cellSz) > avail-total-rowSz {
				return types.Value{}, 0, acct.Hold(overLimitSize(total+rowSz, cellSz))
			}
			rowSz += int64(cellSz)
		}
		if err := acct.Pass(int(rowSz)); err != nil {
			return types.Value{}, 0, err
		}
		total += rowSz
	}
	if total > account.MemoryMax {
		return types.Value{}, 0, acct.Hold(account.MemoryMax + 1)
	}
	holdSize := int(total)
	if err := acct.Hold(holdSize); err != nil {
		return types.Value{}, 0, err
	}
	if len(src.Rows) == 0 {
		return types.ArrayValue(nil), holdSize, nil
	}
	elems := make([]types.Value, len(src.Rows))
	for rowIdx, row := range src.Rows {
		fields := make([]types.Value, len(colIndices))
		for j, colIdx := range colIndices {
			fields[j] = row[colIdx]
		}
		elems[rowIdx] = types.StructValue(fields)
	}
	return types.ArrayValue(elems), holdSize, nil
}

// overLimitSize returns a non-overflowing byte size exceeding MemoryMax so
// account.Statement.Hold emits the standard SIZE_LIMIT_EXCEEDED error.
func overLimitSize(total int64, add int) int {
	if add < 0 || total > account.MemoryMax-int64(add) {
		return account.MemoryMax + 1
	}
	return int(total) + add
}

func (r *Resolver) consumeRef(nk nameKey) int {
	rem, ok := r.remaining[nk]
	if !ok {
		return 0
	}
	rem--
	if rem <= 0 {
		delete(r.remaining, nk)
		return 0
	}
	r.remaining[nk] = rem
	return rem
}

func (r *Resolver) releaseName(nk nameKey) {
	keys, ok := r.byName[nk]
	if !ok {
		return
	}
	for _, ck := range keys {
		if _, exists := r.cache[ck]; exists {
			delete(r.cache, ck)
			r.releases++
		}
	}
	delete(r.byName, nk)
}

func makeNameKey(step int, names []string) nameKey {
	var b []byte
	for _, name := range names {
		b = binary.AppendUvarint(b, uint64(len(name)))
		b = append(b, name...)
	}
	return nameKey{step: step, names: string(b)}
}

func encodeIndices(indices []int) string {
	b := make([]byte, 0, len(indices)*2)
	for _, idx := range indices {
		b = binary.AppendUvarint(b, uint64(idx))
	}
	return string(b)
}

func typeMismatch(entry bind.ParamEntry, msg dberr.Msg) error {
	return typeMismatchAt(entry, opt.None[int](), msg)
}

func typeMismatchAt(entry bind.ParamEntry, row opt.Val[int], msg dberr.Msg) error {
	err := dberr.NewMsg(reasons.TypeMismatch, msg, dberr.FieldInt(reasons.MetadataSqlOffset, int64(entry.Pos)))
	if r, ok := row.Get(); ok {
		return bind.AtRow(err, r)
	}
	if entry.ValueRow > 0 {
		return bind.AtRow(err, entry.ValueRow-1)
	}
	return err
}

// InvalidParamName returns a non-echoing INVALID_VALUE error for a step_params
// key that failed types.CheckName, reporting only its sorted index, length, and
// offending byte position.
func InvalidParamName(name string, sortedIdx int) error {
	if name == "" {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the step_params entry at sorted index %d has an empty parameter name", sortedIdx))
	}
	if len(name) > types.NameMaxBytes {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the step_params entry at sorted index %d has a parameter name of %d bytes, more than the limit of %d bytes of a name", sortedIdx, len(name), types.NameMaxBytes))
	}
	for i := range len(name) {
		switch c := name[i]; {
		case 'a' <= c && c <= 'z', c == '_', '0' <= c && c <= '9' && i > 0:
		case '0' <= c && c <= '9':
			return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the step_params entry at sorted index %d has a parameter name of %d bytes that begins with a digit at position %d; a name begins with a lowercase letter or _", sortedIdx, len(name), i))
		case 'A' <= c && c <= 'Z':
			return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the step_params entry at sorted index %d has a parameter name of %d bytes with an uppercase letter at position %d; write the name in lowercase", sortedIdx, len(name), i))
		default:
			return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the step_params entry at sorted index %d has a parameter name of %d bytes with an invalid byte at position %d; a name has only lowercase letters, digits, and _", sortedIdx, len(name), i))
		}
	}
	return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the step_params entry at sorted index %d has an invalid parameter name of %d bytes", sortedIdx, len(name)))
}
