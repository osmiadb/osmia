package queryprocessor

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// rdMode selects whether a generated relational cluster is shared (no TENANT KEY)
// or tenanted (TENANT KEY (tn)).
type rdMode uint8

const (
	rdModeShared rdMode = iota
	rdModeTenanted
)

func (m rdMode) String() string {
	if m == rdModeTenanted {
		return "tenanted"
	}
	return "shared"
}

const rdTenantType = "rg_tenant"

var rdKeyTypes = [...]sqltypes.Type{sqltypes.Int64, sqltypes.String, sqltypes.Decimal}

func rdKeyTypeOf(n uint64) sqltypes.Type { return rdKeyTypes[n%uint64(len(rdKeyTypes))] }

func rdTypeName(k sqltypes.Type) string {
	name := func(n string) func() string { return func() string { return n } }
	none := func() string { panic("range duality: unsupported column kind " + k.Name()) }
	return k.Match(sqltypes.Cases[func() string]{
		Bool:      none,
		Int64:     name("INT64"),
		Uint64:    none,
		Decimal:   name("DECIMAL(4, 1)"),
		Float64:   none,
		String:    name("STRING"),
		Bytes:     none,
		Uuid:      none,
		Timestamp: none,
		Date:      none,
		Interval:  none,
		Json:      none,
		Array:     name("Array(STRING)"),
		Struct:    none,
		Map:       none,
	})()
}

// rdValue is a column value or SQL NULL for generated schemas and SQL text.
// For Decimal, Int stores hundredths so out-of-scale constants can be expressed
// alongside DECIMAL(4, 1) column values (multiples of 10).
type rdValue struct {
	kind  sqltypes.Type
	null  bool
	intV  int64
	str   string
	elems []string
}

func rdIntVal(n int64) rdValue          { return rdValue{kind: sqltypes.Int64, intV: n} }
func rdStrVal(s string) rdValue         { return rdValue{kind: sqltypes.String, str: s} }
func rdDecVal(h int64) rdValue          { return rdValue{kind: sqltypes.Decimal, intV: h} }
func rdNullVal(k sqltypes.Type) rdValue { return rdValue{kind: k, null: true} }
func rdArrVal(elems ...string) rdValue {
	return rdValue{kind: sqltypes.Array, elems: slices.Clone(elems)}
}

func rdFormatIntSQL(v rdValue) string { return strconv.FormatInt(v.intV, 10) }

var rdValueSQLFormatters = sqltypes.NewTable(sqltypes.Cases[func(rdValue) string]{
	String: func(v rdValue) string {
		return "'" + strings.ReplaceAll(v.str, "'", "''") + "'"
	},
	Decimal: func(v rdValue) string {
		return v.text()
	},
	Array: func(v rdValue) string {
		if len(v.elems) == 0 {
			return "CAST(ARRAY[] AS Array(STRING))"
		}
		parts := make([]string, len(v.elems))
		for i, s := range v.elems {
			parts[i] = "'" + strings.ReplaceAll(s, "'", "''") + "'"
		}
		return "ARRAY[" + strings.Join(parts, ", ") + "]"
	},
	Bool:      rdFormatIntSQL,
	Int64:     rdFormatIntSQL,
	Uint64:    rdFormatIntSQL,
	Float64:   rdFormatIntSQL,
	Bytes:     rdFormatIntSQL,
	Uuid:      rdFormatIntSQL,
	Timestamp: rdFormatIntSQL,
	Date:      rdFormatIntSQL,
	Interval:  rdFormatIntSQL,
	Json:      rdFormatIntSQL,
	Struct:    rdFormatIntSQL,
	Map:       rdFormatIntSQL,
})

func (v rdValue) sql() string {
	if v.null {
		return "NULL"
	}
	return rdValueSQLFormatters.Get(v.kind)(v)
}

func (v rdValue) text() string {
	n, sign := v.intV, ""
	if n < 0 {
		n, sign = -n, "-"
	}
	if n%10 == 0 {
		return fmt.Sprintf("%s%d.%d", sign, n/100, (n%100)/10)
	}
	return fmt.Sprintf("%s%d.%02d", sign, n/100, n%100)
}

func (v rdValue) toHistory() history.Value {
	if v.null {
		return history.NullValue()
	}
	none := func() history.Value { panic("range duality: unsupported value kind " + v.kind.Name()) }
	return v.kind.Match(sqltypes.Cases[func() history.Value]{
		Bool:      none,
		Int64:     func() history.Value { return history.Int64Value(v.intV) },
		Uint64:    none,
		Decimal:   func() history.Value { return history.DecimalValue(v.text()) },
		Float64:   none,
		String:    func() history.Value { return history.StringValue(v.str) },
		Bytes:     none,
		Uuid:      none,
		Timestamp: none,
		Date:      none,
		Interval:  none,
		Json:      none,
		Array: func() history.Value {
			elems := make([]history.Value, len(v.elems))
			for i, s := range v.elems {
				elems[i] = history.StringValue(s)
			}
			return history.ArrayValue(elems...)
		},
		Struct: none,
		Map:    none,
	})()
}

func (a rdValue) equal(b rdValue) bool {
	if a.null || b.null {
		return a.null == b.null
	}
	if a.kind != b.kind {
		return false
	}
	return sqlmodel.SameStoredValue(a.toHistory(), b.toHistory())
}

func rdCompare(a, b rdValue) int {
	c, err := sqlmodel.CompareValues(a.toHistory(), b.toHistory())
	if err != nil {
		panic(fmt.Sprintf("range duality: compare values: %v", err))
	}
	return c
}

func rdKeyHolds(v rdValue) bool {
	if v.null || v.kind != sqltypes.Decimal {
		return true
	}
	return v.intV%10 == 0 && v.intV >= -99990 && v.intV <= 99990
}

func rdNextValue(v rdValue) rdValue {
	same := func() rdValue { return v }
	return v.kind.Match(sqltypes.Cases[func() rdValue]{
		Bool:    same,
		Int64:   func() rdValue { return rdIntVal(v.intV + 1) },
		Uint64:  same,
		Decimal: func() rdValue { return rdDecVal(v.intV + 10) },
		Float64: same,
		String: func() rdValue {
			if len(v.str) == 0 {
				return rdStrVal("a1")
			}
			bs := []byte(v.str)
			last := len(bs) - 1
			if bs[last] < '9' {
				bs[last]++
				return rdStrVal(string(bs))
			}
			if last > 0 && bs[last-1] < 'z' {
				bs[last-1]++
				bs[last] = '0'
				return rdStrVal(string(bs))
			}
			return rdStrVal(v.str + "1")
		},
		Bytes:     same,
		Uuid:      same,
		Timestamp: same,
		Date:      same,
		Interval:  same,
		Json:      same,
		Array:     same,
		Struct:    same,
		Map:       same,
	})()
}

func rdMidValue(lo, hi rdValue) (rdValue, bool) {
	if rdCompare(lo, hi) >= 0 {
		return rdValue{}, false
	}
	none := func() (rdValue, bool) { return rdValue{}, false }
	return lo.kind.Match(sqltypes.Cases[func() (rdValue, bool)]{
		Bool: none,
		Int64: func() (rdValue, bool) {
			if hi.intV-lo.intV >= 2 {
				return rdIntVal(lo.intV + (hi.intV-lo.intV)/2), true
			}
			return rdValue{}, false
		},
		Uint64: none,
		Decimal: func() (rdValue, bool) {
			if hi.intV-lo.intV >= 20 {
				mid := ((lo.intV + hi.intV) / 20) * 10
				if mid <= lo.intV {
					mid = lo.intV + 10
				}
				if mid < hi.intV {
					return rdDecVal(mid), true
				}
			}
			return rdValue{}, false
		},
		Float64: none,
		String: func() (rdValue, bool) {
			cand := rdNextValue(lo)
			if rdCompare(cand, hi) < 0 {
				return cand, true
			}
			cand2 := rdStrVal(lo.str + "5")
			if rdCompare(lo, cand2) < 0 && rdCompare(cand2, hi) < 0 {
				return cand2, true
			}
			return rdValue{}, false
		},
		Bytes:     none,
		Uuid:      none,
		Timestamp: none,
		Date:      none,
		Interval:  none,
		Json:      none,
		Array:     none,
		Struct:    none,
		Map:       none,
	})()
}

func rdOutOfDomainValue(k sqltypes.Type, offset int) rdValue {
	array := func() rdValue { return rdArrVal("s") }
	return k.Match(sqltypes.Cases[func() rdValue]{
		Bool:      array,
		Int64:     func() rdValue { return rdIntVal(100 + int64(offset)*10) },
		Uint64:    array,
		Decimal:   func() rdValue { return rdDecVal(500 + int64(offset)*100) },
		Float64:   array,
		String:    func() rdValue { return rdStrVal(fmt.Sprintf("w%d", offset)) },
		Bytes:     array,
		Uuid:      array,
		Timestamp: array,
		Date:      array,
		Interval:  array,
		Json:      array,
		Array:     array,
		Struct:    array,
		Map:       array,
	})()
}

var (
	rdSeedDomains = sqltypes.NewTable(sqltypes.Cases[[]rdValue]{
		Bool:      nil,
		Int64:     []rdValue{rdIntVal(-10), rdIntVal(0), rdIntVal(10), rdIntVal(20), rdIntVal(30)},
		Uint64:    nil,
		Decimal:   []rdValue{rdDecVal(-100), rdDecVal(0), rdDecVal(100), rdDecVal(200), rdDecVal(300)},
		Float64:   nil,
		String:    []rdValue{rdStrVal("b0"), rdStrVal("d0"), rdStrVal("f0"), rdStrVal("h0")},
		Bytes:     nil,
		Uuid:      nil,
		Timestamp: nil,
		Date:      nil,
		Interval:  nil,
		Json:      nil,
		Array:     nil,
		Struct:    nil,
		Map:       nil,
	})
	rdProbeConstants = sqltypes.NewTable(sqltypes.Cases[[]rdValue]{
		Bool:      nil,
		Int64:     []rdValue{rdIntVal(-15), rdIntVal(-5), rdIntVal(5), rdIntVal(15), rdIntVal(25), rdIntVal(35)},
		Uint64:    nil,
		Decimal:   []rdValue{rdDecVal(-150), rdDecVal(-15), rdDecVal(5), rdDecVal(55), rdDecVal(105), rdDecVal(205), rdDecVal(350)},
		Float64:   nil,
		String:    []rdValue{rdStrVal("a0"), rdStrVal("c0"), rdStrVal("e0"), rdStrVal("g0"), rdStrVal("i0")},
		Bytes:     nil,
		Uuid:      nil,
		Timestamp: nil,
		Date:      nil,
		Interval:  nil,
		Json:      nil,
		Array:     nil,
		Struct:    nil,
		Map:       nil,
	})
	rdTagDomain    = []string{"p", "q", "r"}
	rdTagConstants = []string{"p", "q", "r", "s"}
)

func rdRandomTagArray(r *rand.Rand, alphabet []string) rdValue {
	if r.IntN(4) == 0 {
		return rdValue{kind: sqltypes.Array}
	}
	n := 1 + r.IntN(3)
	elems := make([]string, n)
	for i := range n {
		elems[i] = alphabet[r.IntN(len(alphabet))]
	}
	return rdValue{kind: sqltypes.Array, elems: elems}
}

type rdNamedTenant struct {
	role rdBoundaryRole
	id   string
}

type rdTenantCluster struct {
	target              string
	bucket              uint16
	prevBucket          string
	sameBucketPrev      string
	sameBucketPrefixExt string
	sameBucketNext      string
	nextBucket          string
}

func (tc rdTenantCluster) neighbors() []rdNamedTenant {
	return []rdNamedTenant{
		{role: rdRoleTenantPrevBucket, id: tc.prevBucket},
		{role: rdRoleTenantSameBucketPrev, id: tc.sameBucketPrev},
		{role: rdRoleTenantSameBucketPrefixExt, id: tc.sameBucketPrefixExt},
		{role: rdRoleTenantSameBucketNext, id: tc.sameBucketNext},
		{role: rdRoleTenantNextBucket, id: tc.nextBucket},
	}
}

func (tc rdTenantCluster) all() []string {
	return []string{
		tc.target,
		tc.prevBucket,
		tc.sameBucketPrev,
		tc.sameBucketPrefixExt,
		tc.sameBucketNext,
		tc.nextBucket,
	}
}

// rdSynthesizeTenantCluster computes the target tenant and 5 adjacent neighbors
// directly from keyspace.BucketOf so the test shares the production bucket hash.
func rdSynthesizeTenantCluster(seed uint64, typeID ids.TenantTypeID) rdTenantCluster {
	var target string
	var bucket uint16
	for i := uint64(0); ; i++ {
		cand := fmt.Sprintf("m%d_%d", seed, i)
		b := keyspace.BucketOf(typeID, cand)
		if b >= 1 && b <= keyspace.BucketCount-2 {
			target, bucket = cand, b
			break
		}
	}
	find := func(prefix string, want uint16, extra func(string) bool) string {
		for i := 0; ; i++ {
			cand := prefix + strconv.Itoa(i)
			if keyspace.BucketOf(typeID, cand) == want && (extra == nil || extra(cand)) {
				return cand
			}
		}
	}
	prefixExt := find(target+"_x", bucket, nil)
	return rdTenantCluster{
		target:              target,
		bucket:              bucket,
		prevBucket:          find(fmt.Sprintf("pb%d_", seed), bucket-1, nil),
		sameBucketPrev:      find(fmt.Sprintf("a%d_", seed), bucket, func(s string) bool { return s < target }),
		sameBucketPrefixExt: prefixExt,
		sameBucketNext:      find(fmt.Sprintf("z%d_", seed), bucket, func(s string) bool { return s > prefixExt }),
		nextBucket:          find(fmt.Sprintf("nb%d_", seed), bucket+1, nil),
	}
}

type rdColumnDef struct {
	name        string
	kind        sqltypes.Type
	nullable    bool
	isTenant    bool
	nominalType string
	refTarget   string
	linkName    string
}

func (c rdColumnDef) sqlType() string {
	base := rdTypeName(c.kind)
	if c.nominalType != "" {
		base = c.nominalType
	}
	if c.nullable {
		return "Nullable(" + base + ")"
	}
	return base
}

type rdUniqueDef struct {
	name    string
	columns []int
}

type rdIndexDef struct {
	name    string
	keyType string
	col     int
	isArray bool
}

type rdIncomingLinkDef struct {
	table    string
	colName  string
	colPos   int
	keyLeads bool
}

type rdTableDef struct {
	name         string
	hasTenant    bool
	tenantCol    int
	columns      []rdColumnDef
	pk           []int
	uniques      []rdUniqueDef
	indexes      []rdIndexDef
	incoming     []rdIncomingLinkDef
	extraScalars []int
	tagsCol      int
	vCol         int
	padCol       int
}

func (t *rdTableDef) colPos(name string) int {
	for i, c := range t.columns {
		if c.name == name {
			return i
		}
	}
	return -1
}

func (t *rdTableDef) isPKCol(col int) bool { return slices.Contains(t.pk, col) }

func (t *rdTableDef) bitmapIndexOn(col int) (rdIndexDef, bool) {
	for _, ix := range t.indexes {
		if ix.col == col {
			return ix, true
		}
	}
	return rdIndexDef{}, false
}

func (t *rdTableDef) uniqueByName(name string) (rdUniqueDef, bool) {
	for _, u := range t.uniques {
		if u.name == name {
			return u, true
		}
	}
	return rdUniqueDef{}, false
}

func (t *rdTableDef) createSQL() string {
	var b strings.Builder
	b.WriteString("CREATE TABLE " + t.name + " (")
	for i, c := range t.columns {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(c.name + " " + c.sqlType())
	}
	pkNames := make([]string, len(t.pk))
	for i, c := range t.pk {
		pkNames[i] = t.columns[c].name
	}
	b.WriteString(", PRIMARY KEY (" + strings.Join(pkNames, ", ") + ")")
	for _, u := range t.uniques {
		uNames := make([]string, len(u.columns))
		for i, c := range u.columns {
			uNames[i] = t.columns[c].name
		}
		b.WriteString(", CONSTRAINT " + u.name + " UNIQUE (" + strings.Join(uNames, ", ") + ")")
	}
	for _, ix := range t.indexes {
		if ix.keyType == "INDEX" {
			b.WriteString(", INDEX (" + t.columns[ix.col].name + ")")
		}
	}
	for _, c := range t.columns {
		if c.refTarget != "" {
			b.WriteString(", LINK " + c.linkName + " (" + c.name + ") TO " + c.refTarget + " ENFORCED")
		}
	}
	b.WriteString(")")
	if t.hasTenant {
		b.WriteString(" TENANT KEY (" + t.columns[t.tenantCol].name + ")")
	}
	return b.String()
}

func (t *rdTableDef) insertSQL(row []rdValue) string {
	cols := make([]string, 0, len(t.columns))
	vals := make([]string, 0, len(t.columns))
	for i, c := range t.columns {
		if c.isTenant {
			continue
		}
		cols = append(cols, c.name)
		vals = append(vals, row[i].sql())
	}
	return "INSERT INTO " + t.name + " (" + strings.Join(cols, ", ") + ") VALUES (" + strings.Join(vals, ", ") + ")"
}

func (t *rdTableDef) extractPK(row []rdValue) []rdValue {
	out := make([]rdValue, len(t.pk))
	for i, c := range t.pk {
		out[i] = row[c]
	}
	return out
}

func (t *rdTableDef) buildUpdateSQL(oldPK []rdValue, setCols []int, newVals []rdValue) string {
	sets := make([]string, len(setCols))
	for i, c := range setCols {
		sets[i] = t.columns[c].name + " = " + newVals[c].sql()
	}
	return "UPDATE " + t.name + " SET " + strings.Join(sets, ", ") + " WHERE " + t.pkWhereSQL(oldPK)
}

func (t *rdTableDef) buildDeleteSQL(oldPK []rdValue) string {
	return "DELETE FROM " + t.name + " WHERE " + t.pkWhereSQL(oldPK)
}

func (t *rdTableDef) pkWhereSQL(pk []rdValue) string {
	parts := make([]string, len(t.pk))
	for i, c := range t.pk {
		parts[i] = t.columns[c].name + " = " + pk[i].sql()
	}
	return strings.Join(parts, " AND ")
}

type rdCluster struct {
	seed       uint64
	mode       rdMode
	tenants    rdTenantCluster
	tables     map[string]*rdTableDef
	tableOrder []string
	// seedRows stores the immutable initial rows per tenant and table for
	// synthesizing boundary probes from the real initial dataset.
	seedRows map[string]map[string][][]rdValue
	// seedSQLs holds the INSERT statements for seeding and resetting each tenant.
	seedSQLs map[string][]string
}

func newRDCluster(seed uint64, mode rdMode, typeID ids.TenantTypeID) *rdCluster {
	r := rand.New(rand.NewPCG(seed+17, seed*31+97))
	hasTenant := mode == rdModeTenanted
	var tc rdTenantCluster
	if hasTenant {
		tc = rdSynthesizeTenantCluster(seed, typeID)
	}
	kX := rdKeyTypeOf(seed)
	kY := rdKeyTypeOf(seed + 1)
	kZ := rdKeyTypeOf(seed + 2)
	kU1 := rdKeyTypeOf(seed + 1)
	kU2 := rdKeyTypeOf(seed + 2)
	cK0 := rdKeyTypeOf(seed + 1)
	cK1 := rdKeyTypeOf(seed + 2)

	addTenant := func(cols []rdColumnDef) ([]rdColumnDef, int) {
		if !hasTenant {
			return cols, -1
		}
		return append([]rdColumnDef{{name: "tn", kind: sqltypes.String, isTenant: true, nominalType: rdTenantType}}, cols...), 0
	}
	off := 0
	if hasTenant {
		off = 1
	}

	pCols, pTen := addTenant([]rdColumnDef{
		{name: "id", kind: sqltypes.Int64, nominalType: "p_id"},
		{name: "mgr", kind: sqltypes.Int64, nullable: true, nominalType: "p_id", refTarget: "p", linkName: "mgr_lnk"},
		{name: "x", kind: kX, nullable: true},
		{name: "y", kind: kY, nullable: true},
		{name: "z", kind: kZ, nullable: true},
		{name: "u1", kind: kU1, nullable: true},
		{name: "u2", kind: kU2, nullable: true},
		{name: "tags", kind: sqltypes.Array},
		{name: "v", kind: sqltypes.Int64},
		{name: "pad", kind: sqltypes.String},
	})
	pTbl := &rdTableDef{
		name:      "p",
		hasTenant: hasTenant,
		tenantCol: pTen,
		columns:   pCols,
		pk:        []int{off + 0},
		uniques: []rdUniqueDef{
			{name: "u1_single", columns: []int{off + 5}},
			{name: "u2_comp", columns: []int{off + 5, off + 6}},
		},
		indexes: []rdIndexDef{
			{name: "x", keyType: "INDEX", col: off + 2},
			{name: "y", keyType: "INDEX", col: off + 3},
			{name: "z", keyType: "INDEX", col: off + 4},
			{name: "tags", keyType: "INDEX", col: off + 7, isArray: true},
			{name: "mgr", keyType: "INDEX", col: off + 1},
		},
		extraScalars: []int{off + 2, off + 3, off + 4},
		tagsCol:      off + 7,
		vCol:         off + 8,
		padCol:       off + 9,
	}

	cRefCols, cRefTen := addTenant([]rdColumnDef{
		{name: "k0", kind: cK0},
		{name: "k1", kind: cK1},
		{name: "parent", kind: sqltypes.Int64, nullable: true, nominalType: "p_id", refTarget: "p", linkName: "parent_lnk"},
		{name: "x", kind: kY, nullable: true},
		{name: "y", kind: kZ, nullable: true},
		{name: "u1", kind: kX, nullable: true},
		{name: "tags", kind: sqltypes.Array},
		{name: "v", kind: sqltypes.Int64},
		{name: "pad", kind: sqltypes.String},
	})
	cRefIndexes := []rdIndexDef{
		{name: "x", keyType: "INDEX", col: off + 3},
		{name: "y", keyType: "INDEX", col: off + 4},
		{name: "tags", keyType: "INDEX", col: off + 6, isArray: true},
		{name: "parent", keyType: "INDEX", col: off + 2},
	}
	if r.IntN(2) == 0 {
		cRefIndexes = append(cRefIndexes, rdIndexDef{name: "k1", keyType: "INDEX", col: off + 1})
	}
	cRefTbl := &rdTableDef{
		name:         "c_ref",
		hasTenant:    hasTenant,
		tenantCol:    cRefTen,
		columns:      cRefCols,
		pk:           []int{off + 0, off + 1},
		uniques:      []rdUniqueDef{{name: "u_c", columns: []int{off + 5}}},
		indexes:      cRefIndexes,
		extraScalars: []int{off + 3, off + 4},
		tagsCol:      off + 6,
		vCol:         off + 7,
		padCol:       off + 8,
	}

	cLeadCols, cLeadTen := addTenant([]rdColumnDef{
		{name: "parent", kind: sqltypes.Int64, nominalType: "p_id", refTarget: "p", linkName: "parent_lnk"},
		{name: "seq", kind: sqltypes.Int64},
		{name: "x", kind: kX, nullable: true},
		{name: "v", kind: sqltypes.Int64},
		{name: "pad", kind: sqltypes.String},
	})
	cLeadTbl := &rdTableDef{
		name:         "c_lead",
		hasTenant:    hasTenant,
		tenantCol:    cLeadTen,
		columns:      cLeadCols,
		pk:           []int{off + 0, off + 1},
		indexes:      []rdIndexDef{{name: "x", keyType: "INDEX", col: off + 2}},
		extraScalars: []int{off + 2},
		tagsCol:      -1,
		vCol:         off + 3,
		padCol:       off + 4,
	}

	logCols, logTen := addTenant([]rdColumnDef{
		{name: "id", kind: sqltypes.Int64},
	})
	logTbl := &rdTableDef{
		name:      "log",
		hasTenant: hasTenant,
		tenantCol: logTen,
		columns:   logCols,
		pk:        []int{off + 0},
		tagsCol:   -1,
		vCol:      -1,
		padCol:    -1,
	}

	nbCols, nbTen := addTenant([]rdColumnDef{
		{name: "id", kind: sqltypes.Int64},
		{name: "u", kind: kU1, nullable: true},
		{name: "w", kind: kZ, nullable: true},
		{name: "v", kind: sqltypes.Int64},
		{name: "pad", kind: sqltypes.String},
	})
	nbTbl := &rdTableDef{
		name:      "nb",
		hasTenant: hasTenant,
		tenantCol: nbTen,
		columns:   nbCols,
		pk:        []int{off + 0},
		uniques:   []rdUniqueDef{{name: "u_nb", columns: []int{off + 1}}},
		tagsCol:   -1,
		vCol:      off + 3,
		padCol:    off + 4,
	}

	pTbl.incoming = []rdIncomingLinkDef{
		{table: "p", colName: "mgr", colPos: off + 1, keyLeads: false},
		{table: "c_ref", colName: "parent", colPos: off + 2, keyLeads: false},
		{table: "c_lead", colName: "parent", colPos: off + 0, keyLeads: true},
	}

	c := &rdCluster{
		seed:    seed,
		mode:    mode,
		tenants: tc,
		tables: map[string]*rdTableDef{
			"p":      pTbl,
			"c_ref":  cRefTbl,
			"c_lead": cLeadTbl,
			"log":    logTbl,
			"nb":     nbTbl,
		},
		tableOrder: []string{"p", "c_ref", "c_lead", "log", "nb"},
		seedRows:   map[string]map[string][][]rdValue{},
		seedSQLs:   map[string][]string{},
	}
	c.populateSeed()
	return c
}

func (c *rdCluster) createDDL() []string {
	out := make([]string, 0, len(c.tableOrder)+2)
	out = append(out, "CREATE TYPE p_id AS INT64", "CREATE TENANT TYPE IF NOT EXISTS "+rdTenantType+" AS STRING")
	for _, name := range c.tableOrder {
		out = append(out, c.tables[name].createSQL())
	}
	return out
}

func (c *rdCluster) targetTenant() string {
	if c.mode == rdModeTenanted {
		return c.tenants.target
	}
	return ""
}

func (c *rdCluster) allTenants() []string {
	if c.mode == rdModeShared {
		return []string{""}
	}
	return c.tenants.all()
}

func (c *rdCluster) populateSeed() {
	pTbl := c.tables["p"]
	cRefTbl := c.tables["c_ref"]
	cLeadTbl := c.tables["c_lead"]
	nbTbl := c.tables["nb"]

	pIDs := []int64{-10, 0, 10, 20, 30, 40, 50}
	mgrOf := map[int64]rdValue{
		-10: rdNullVal(sqltypes.Int64),
		0:   rdNullVal(sqltypes.Int64),
		10:  rdIntVal(0),
		20:  rdIntVal(10),
		30:  rdIntVal(20),
		40:  rdNullVal(sqltypes.Int64),
		50:  rdNullVal(sqltypes.Int64),
	}
	makePad := func(i int) rdValue {
		return rdStrVal(strings.Repeat(string(rune('a'+i%6)), 8+(i%4)*12))
	}

	for _, ten := range c.allTenants() {
		tr := rand.New(rand.NewPCG(c.seed+1001, 42))
		rowsByTable := map[string][][]rdValue{}
		var sqls []string

		u1Domain := rdSeedDomains.Get(pTbl.columns[pTbl.colPos("u1")].kind)
		u2Domain := rdSeedDomains.Get(pTbl.columns[pTbl.colPos("u2")].kind)
		xDomain := rdSeedDomains.Get(pTbl.columns[pTbl.colPos("x")].kind)
		yDomain := rdSeedDomains.Get(pTbl.columns[pTbl.colPos("y")].kind)
		zDomain := rdSeedDomains.Get(pTbl.columns[pTbl.colPos("z")].kind)

		for i, id := range pIDs {
			row := make([]rdValue, len(pTbl.columns))
			if pTbl.hasTenant {
				row[pTbl.tenantCol] = rdStrVal(ten)
			}
			row[pTbl.colPos("id")] = rdIntVal(id)
			row[pTbl.colPos("mgr")] = mgrOf[id]
			if i == 0 {
				row[pTbl.colPos("x")] = rdNullVal(xDomain[0].kind)
			} else {
				row[pTbl.colPos("x")] = xDomain[(i-1)%len(xDomain)]
			}
			if i == 1 {
				row[pTbl.colPos("y")] = rdNullVal(yDomain[0].kind)
			} else {
				row[pTbl.colPos("y")] = yDomain[i%len(yDomain)]
			}
			if i == 2 {
				row[pTbl.colPos("z")] = rdNullVal(zDomain[0].kind)
			} else {
				row[pTbl.colPos("z")] = zDomain[(len(zDomain)-1)-(i%len(zDomain))]
			}
			if i >= 1 && i-1 < len(u1Domain) {
				row[pTbl.colPos("u1")] = u1Domain[i-1]
			} else {
				row[pTbl.colPos("u1")] = rdNullVal(u1Domain[0].kind)
			}
			if i%2 == 0 {
				row[pTbl.colPos("u2")] = rdNullVal(u2Domain[0].kind)
			} else {
				row[pTbl.colPos("u2")] = u2Domain[i%len(u2Domain)]
			}
			row[pTbl.colPos("tags")] = rdRandomTagArray(tr, rdTagDomain)
			row[pTbl.colPos("v")] = rdIntVal(int64(i * 10))
			row[pTbl.colPos("pad")] = makePad(i)
			rowsByTable["p"] = append(rowsByTable["p"], row)
			sqls = append(sqls, pTbl.insertSQL(row))
		}

		k0Dom := rdSeedDomains.Get(cRefTbl.columns[cRefTbl.colPos("k0")].kind)
		k1Dom := rdSeedDomains.Get(cRefTbl.columns[cRefTbl.colPos("k1")].kind)
		cxDom := rdSeedDomains.Get(cRefTbl.columns[cRefTbl.colPos("x")].kind)
		cyDom := rdSeedDomains.Get(cRefTbl.columns[cRefTbl.colPos("y")].kind)
		cuDom := rdSeedDomains.Get(cRefTbl.columns[cRefTbl.colPos("u1")].kind)
		parentChoices := []rdValue{rdNullVal(sqltypes.Int64), rdIntVal(0), rdIntVal(10), rdIntVal(20), rdIntVal(30), rdIntVal(10)}
		cIdx := 0
		for i0 := range min(3, len(k0Dom)) {
			for i1 := range min(2, len(k1Dom)) {
				row := make([]rdValue, len(cRefTbl.columns))
				if cRefTbl.hasTenant {
					row[cRefTbl.tenantCol] = rdStrVal(ten)
				}
				row[cRefTbl.colPos("k0")] = k0Dom[i0]
				row[cRefTbl.colPos("k1")] = k1Dom[i1]
				row[cRefTbl.colPos("parent")] = parentChoices[cIdx%len(parentChoices)]
				if cIdx == 0 {
					row[cRefTbl.colPos("x")] = rdNullVal(cxDom[0].kind)
				} else {
					row[cRefTbl.colPos("x")] = cxDom[cIdx%len(cxDom)]
				}
				row[cRefTbl.colPos("y")] = cyDom[(cIdx+1)%len(cyDom)]
				if cIdx < len(cuDom) {
					row[cRefTbl.colPos("u1")] = cuDom[cIdx]
				} else {
					row[cRefTbl.colPos("u1")] = rdNullVal(cuDom[0].kind)
				}
				row[cRefTbl.colPos("tags")] = rdRandomTagArray(tr, rdTagDomain)
				row[cRefTbl.colPos("v")] = rdIntVal(int64(cIdx * 5))
				row[cRefTbl.colPos("pad")] = makePad(cIdx + 2)
				rowsByTable["c_ref"] = append(rowsByTable["c_ref"], row)
				sqls = append(sqls, cRefTbl.insertSQL(row))
				cIdx++
			}
		}

		clXDom := rdSeedDomains.Get(cLeadTbl.columns[cLeadTbl.colPos("x")].kind)
		for i, ls := range []struct{ parent, seq int64 }{{0, 10}, {0, 20}, {10, 10}, {20, 10}} {
			row := make([]rdValue, len(cLeadTbl.columns))
			if cLeadTbl.hasTenant {
				row[cLeadTbl.tenantCol] = rdStrVal(ten)
			}
			row[cLeadTbl.colPos("parent")] = rdIntVal(ls.parent)
			row[cLeadTbl.colPos("seq")] = rdIntVal(ls.seq)
			row[cLeadTbl.colPos("x")] = clXDom[i%len(clXDom)]
			row[cLeadTbl.colPos("v")] = rdIntVal(int64(i * 3))
			row[cLeadTbl.colPos("pad")] = makePad(i + 4)
			rowsByTable["c_lead"] = append(rowsByTable["c_lead"], row)
			sqls = append(sqls, cLeadTbl.insertSQL(row))
		}

		nbUDom := rdSeedDomains.Get(nbTbl.columns[nbTbl.colPos("u")].kind)
		nbWDom := rdSeedDomains.Get(nbTbl.columns[nbTbl.colPos("w")].kind)
		for i, id := range []int64{-10, 0, 10, 20, 30} {
			row := make([]rdValue, len(nbTbl.columns))
			if nbTbl.hasTenant {
				row[nbTbl.tenantCol] = rdStrVal(ten)
			}
			row[nbTbl.colPos("id")] = rdIntVal(id)
			if i == 1 || i == 3 {
				row[nbTbl.colPos("u")] = rdNullVal(nbUDom[0].kind)
			} else {
				row[nbTbl.colPos("u")] = nbUDom[i/2]
			}
			if i%2 == 0 {
				row[nbTbl.colPos("w")] = nbWDom[(i/2)%2]
			} else {
				row[nbTbl.colPos("w")] = rdNullVal(nbWDom[0].kind)
			}
			row[nbTbl.colPos("v")] = rdIntVal(int64(i * 7))
			row[nbTbl.colPos("pad")] = makePad(i + 1)
			rowsByTable["nb"] = append(rowsByTable["nb"], row)
			sqls = append(sqls, nbTbl.insertSQL(row))
		}

		c.seedRows[ten] = rowsByTable
		c.seedSQLs[ten] = sqls
	}
}
