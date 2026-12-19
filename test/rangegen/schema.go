package rangegen

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
)

// Mode selects whether a generated relational Cluster is shared (Shard 0, no
// TENANT KEY) or tenanted (TENANT KEY (tn), Data Shards).
type Mode int

const (
	ModeShared Mode = iota
	ModeTenanted
)

// String returns the human-readable name of m.
func (m Mode) String() string {
	if m == ModeTenanted {
		return "tenanted"
	}
	return "shared"
}

// ColumnDef describes one column of a generated TableDef.
type ColumnDef struct {
	Name        string
	Kind        sqltypes.Type
	Nullable    bool
	IsTenant    bool
	NominalType string // non-empty for nominal types (e.g. "p_id")
	RefTarget   string // non-empty for LINK constituent columns
	LinkName    string // LINK name on the table when RefTarget != ""
}

// SQLType returns the DDL type declaration of c.
func (c ColumnDef) SQLType() string {
	base := TypeName(c.Kind)
	if c.NominalType != "" {
		base = c.NominalType
	}
	if c.Nullable {
		return "Nullable(" + base + ")"
	}
	return base
}

// UniqueDef describes a UNIQUE constraint on a TableDef.
type UniqueDef struct {
	Name    string
	Columns []int // column positions in TableDef.Columns
}

// IndexDef describes a single-column bitmap index (explicit INDEX or automatic
// RefKey) on a TableDef.
type IndexDef struct {
	Name    string // column name (also key_name in EXPLAIN)
	KeyType string // "INDEX" or "REF"
	Col     int    // column position in TableDef.Columns
	IsArray bool
}

// IncomingLinkDef describes an incoming REF link pointing to this TableDef.
type IncomingLinkDef struct {
	Table    string
	ColName  string
	ColPos   int
	KeyLeads bool // true when Ref column is the leading column of child's PK
}

// TableDef describes one table in a generated relational Cluster.
type TableDef struct {
	Name         string
	HasTenant    bool
	TenantCol    int // column position of tn, or -1
	Columns      []ColumnDef
	PK           []int // column positions of PRIMARY KEY
	Uniques      []UniqueDef
	Indexes      []IndexDef // INDEXes, with those of the LINK columns
	Incoming     []IncomingLinkDef
	ExtraScalars []int // positions of nullable scalar indexed columns (x, y, z...)
	TagsCol      int   // position of tags Array(STRING) column, or -1
	VCol         int   // position of unindexed v INT64 column
	PadCol       int   // position of unindexed pad STRING column, or -1
}

// ColPos returns the position of column name in t, or -1 if absent.
func (t *TableDef) ColPos(name string) int {
	for i, c := range t.Columns {
		if c.Name == name {
			return i
		}
	}
	return -1
}

// IsPKCol reports whether col is part of t's PRIMARY KEY.
func (t *TableDef) IsPKCol(col int) bool {
	return slices.Contains(t.PK, col)
}

// KeyLeads reports whether col is the leading column of t's PRIMARY KEY.
func (t *TableDef) KeyLeads(col int) bool {
	return len(t.PK) > 0 && t.PK[0] == col
}

// BitmapIndexOn returns the IndexDef on column col, if any.
func (t *TableDef) BitmapIndexOn(col int) (IndexDef, bool) {
	for _, ix := range t.Indexes {
		if ix.Col == col {
			return ix, true
		}
	}
	return IndexDef{}, false
}

// UniqueByName returns the UniqueDef named name, if any.
func (t *TableDef) UniqueByName(name string) (UniqueDef, bool) {
	for _, u := range t.Uniques {
		if u.Name == name {
			return u, true
		}
	}
	return UniqueDef{}, false
}

// SortedUniques returns t.Uniques sorted by constraint name in byte order.
func (t *TableDef) SortedUniques() []UniqueDef {
	out := slices.Clone(t.Uniques)
	slices.SortFunc(out, func(a, b UniqueDef) int { return strings.Compare(a.Name, b.Name) })
	return out
}

// RefColumns returns the column positions of all REF columns on t.
func (t *TableDef) RefColumns() []int {
	var out []int
	for i, c := range t.Columns {
		if c.RefTarget != "" {
			out = append(out, i)
		}
	}
	return out
}

// KeyColumns returns the column names of the key (keyType, keyName) of t.
func (t *TableDef) KeyColumns(keyType, keyName string) ([]string, bool) {
	switch keyType {
	case "PRIMARY_KEY":
		if keyName != "" {
			return nil, false
		}
		out := make([]string, len(t.PK))
		for i, c := range t.PK {
			out[i] = t.Columns[c].Name
		}
		return out, true
	case "UNIQUE":
		u, ok := t.UniqueByName(keyName)
		if !ok {
			return nil, false
		}
		out := make([]string, len(u.Columns))
		for i, c := range u.Columns {
			out[i] = t.Columns[c].Name
		}
		return out, true
	case "INDEX":
		for _, ix := range t.Indexes {
			if ix.KeyType == keyType && ix.Name == keyName {
				return []string{t.Columns[ix.Col].Name}, true
			}
		}
		return nil, false
	default:
		return nil, false
	}
}

// CreateSQL returns the CREATE TABLE DDL statement for t.
func (t *TableDef) CreateSQL() string {
	var b strings.Builder
	b.WriteString("CREATE TABLE " + t.Name + " (")
	for i, c := range t.Columns {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(c.Name + " " + c.SQLType())
	}
	pkNames := make([]string, len(t.PK))
	for i, c := range t.PK {
		pkNames[i] = t.Columns[c].Name
	}
	b.WriteString(", PRIMARY KEY (" + strings.Join(pkNames, ", ") + ")")
	for _, u := range t.Uniques {
		uNames := make([]string, len(u.Columns))
		for i, c := range u.Columns {
			uNames[i] = t.Columns[c].Name
		}
		b.WriteString(", CONSTRAINT " + u.Name + " UNIQUE (" + strings.Join(uNames, ", ") + ")")
	}
	for _, ix := range t.Indexes {
		if ix.KeyType == "INDEX" {
			b.WriteString(", INDEX (" + t.Columns[ix.Col].Name + ")")
		}
	}
	for _, c := range t.Columns {
		if c.RefTarget != "" {
			b.WriteString(", LINK " + c.LinkName + " (" + c.Name + ") TO " + c.RefTarget + " ENFORCED")
		}
	}
	b.WriteString(")")
	if t.HasTenant {
		b.WriteString(" TENANT KEY (" + t.Columns[t.TenantCol].Name + ")")
	}
	return b.String()
}

// InsertSQL returns an INSERT INTO t (...) VALUES (...) statement for row.
// When omitTenant is true (in ModeTenanted transactions where tenant_id is set
// by the request), the tenant column is omitted so the server fills it.
func (t *TableDef) InsertSQL(row []Value) string {
	cols := make([]string, 0, len(t.Columns))
	vals := make([]string, 0, len(t.Columns))
	for i, c := range t.Columns {
		if c.IsTenant {
			continue
		}
		cols = append(cols, c.Name)
		vals = append(vals, row[i].SQL())
	}
	return "INSERT INTO " + t.Name + " (" + strings.Join(cols, ", ") + ") VALUES (" + strings.Join(vals, ", ") + ")"
}

// SelectAllSQL returns a SELECT reading all columns of t in definition order.
func (t *TableDef) SelectAllSQL() string {
	cols := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		cols[i] = c.Name
	}
	return "SELECT " + strings.Join(cols, ", ") + " FROM " + t.Name
}

// Cluster is a relational multi-table schema with:
//   - p:      parent & self-REF table (1-col PK, mgr Nullable(REF(p)), scalar
//     INDEXes x/y/z, single & composite Nullable UNIQUE u_single(u1) and
//     u_comp(u1, u2), Array(STRING) INDEX tags, unindexed v and pad)
//   - c_ref:  non-leading REF child (composite PK (k0, k1) across scalar kinds,
//     non-leading parent Nullable(REF(p)) -> key_type='REF', scalar INDEXes
//     x/y, optional INDEX(k1), UNIQUE u_c(u1), Array(STRING) INDEX tags, v, pad)
//   - c_lead: PK-leading REF child (composite PK (parent, seq) with KeyLeads==true
//     -> checkNoLink uses key_type='PRIMARY_KEY', INDEX(x), v, pad)
//   - log:    write-anchor table (id INT64)
//   - nb:     a table without a bitmap index (PRIMARY KEY (id), Nullable
//     UNIQUE u_nb(u), unindexed Nullable w, v, pad)
type Cluster struct {
	Seed       uint64
	Mode       Mode
	Tenants    TenantCluster
	Tables     map[string]*TableDef
	TableOrder []string // creation order: p, c_ref, c_lead, log, nb
}

// NewCluster builds a deterministic relational Cluster for seed and mode.
// typeID is the object ID of the tenant type TenantType of the database,
// which places the tenants of a ModeTenanted Cluster in their buckets.
func NewCluster(seed uint64, mode Mode, typeID uint64) *Cluster {
	r := rand.New(rand.NewPCG(seed+17, seed*31+97))
	hasTenant := mode == ModeTenanted
	var tc TenantCluster
	if hasTenant {
		tc = SynthesizeTenantCluster(seed, typeID)
	}

	// Rotate scalar kinds deterministically across seeds so Int64, String, and
	// Decimal(4,1) are exercised across PKs, UNIQUEs, and bitmap INDEXes.
	kX := keyTypeOf(seed)
	kY := keyTypeOf(seed + 1)
	kZ := keyTypeOf(seed + 2)
	kU1 := keyTypeOf(seed + 1)
	kU2 := keyTypeOf(seed + 2)
	cK0 := keyTypeOf(seed + 1)
	cK1 := keyTypeOf(seed + 2)

	addTenant := func(cols []ColumnDef) ([]ColumnDef, int) {
		if !hasTenant {
			return cols, -1
		}
		return append([]ColumnDef{{Name: "tn", Kind: sqltypes.String, IsTenant: true, NominalType: TenantType}}, cols...), 0
	}

	// 1. Parent + Self-LINK table p.
	pCols, pTen := addTenant([]ColumnDef{
		{Name: "id", Kind: sqltypes.Int64, NominalType: "p_id"},
		{Name: "mgr", Kind: sqltypes.Int64, Nullable: true, NominalType: "p_id", RefTarget: "p", LinkName: "mgr_lnk"},
		{Name: "x", Kind: kX, Nullable: true},
		{Name: "y", Kind: kY, Nullable: true},
		{Name: "z", Kind: kZ, Nullable: true},
		{Name: "u1", Kind: kU1, Nullable: true},
		{Name: "u2", Kind: kU2, Nullable: true},
		{Name: "tags", Kind: sqltypes.Array},
		{Name: "v", Kind: sqltypes.Int64},
		{Name: "pad", Kind: sqltypes.String},
	})
	off := 0
	if hasTenant {
		off = 1
	}
	pTbl := &TableDef{
		Name:      "p",
		HasTenant: hasTenant,
		TenantCol: pTen,
		Columns:   pCols,
		PK:        []int{off + 0},
		Uniques: []UniqueDef{
			{Name: "u1_single", Columns: []int{off + 5}},
			{Name: "u2_comp", Columns: []int{off + 5, off + 6}},
		},
		Indexes: []IndexDef{
			{Name: "x", KeyType: "INDEX", Col: off + 2},
			{Name: "y", KeyType: "INDEX", Col: off + 3},
			{Name: "z", KeyType: "INDEX", Col: off + 4},
			{Name: "tags", KeyType: "INDEX", Col: off + 7, IsArray: true},
			{Name: "mgr", KeyType: "INDEX", Col: off + 1},
		},
		ExtraScalars: []int{off + 2, off + 3, off + 4},
		TagsCol:      off + 7,
		VCol:         off + 8,
		PadCol:       off + 9,
	}

	// 2. Non-leading LINK child table c_ref.
	cRefCols, cRefTen := addTenant([]ColumnDef{
		{Name: "k0", Kind: cK0},
		{Name: "k1", Kind: cK1},
		{Name: "parent", Kind: sqltypes.Int64, Nullable: true, NominalType: "p_id", RefTarget: "p", LinkName: "parent_lnk"},
		{Name: "x", Kind: kY, Nullable: true},
		{Name: "y", Kind: kZ, Nullable: true},
		{Name: "u1", Kind: kX, Nullable: true},
		{Name: "tags", Kind: sqltypes.Array},
		{Name: "v", Kind: sqltypes.Int64},
		{Name: "pad", Kind: sqltypes.String},
	})
	cRefIndexes := []IndexDef{
		{Name: "x", KeyType: "INDEX", Col: off + 3},
		{Name: "y", KeyType: "INDEX", Col: off + 4},
		{Name: "tags", KeyType: "INDEX", Col: off + 6, IsArray: true},
		{Name: "parent", KeyType: "INDEX", Col: off + 2},
	}
	if r.IntN(2) == 0 {
		cRefIndexes = append(cRefIndexes, IndexDef{Name: "k1", KeyType: "INDEX", Col: off + 1})
	}
	cRefTbl := &TableDef{
		Name:      "c_ref",
		HasTenant: hasTenant,
		TenantCol: cRefTen,
		Columns:   cRefCols,
		PK:        []int{off + 0, off + 1},
		Uniques: []UniqueDef{
			{Name: "u_c", Columns: []int{off + 5}},
		},
		Indexes:      cRefIndexes,
		ExtraScalars: []int{off + 3, off + 4},
		TagsCol:      off + 6,
		VCol:         off + 7,
		PadCol:       off + 8,
	}

	// 3. PK-leading LINK child table c_lead (KeyLeads == true -> no index).
	cLeadCols, cLeadTen := addTenant([]ColumnDef{
		{Name: "parent", Kind: sqltypes.Int64, NominalType: "p_id", RefTarget: "p", LinkName: "parent_lnk"},
		{Name: "seq", Kind: sqltypes.Int64},
		{Name: "x", Kind: kX, Nullable: true},
		{Name: "v", Kind: sqltypes.Int64},
		{Name: "pad", Kind: sqltypes.String},
	})
	cLeadTbl := &TableDef{
		Name:         "c_lead",
		HasTenant:    hasTenant,
		TenantCol:    cLeadTen,
		Columns:      cLeadCols,
		PK:           []int{off + 0, off + 1},
		Indexes:      []IndexDef{{Name: "x", KeyType: "INDEX", Col: off + 2}},
		ExtraScalars: []int{off + 2},
		TagsCol:      -1,
		VCol:         off + 3,
		PadCol:       off + 4,
	}

	// 4. Write-anchor table log.
	logCols, logTen := addTenant([]ColumnDef{
		{Name: "id", Kind: sqltypes.Int64},
	})
	logTbl := &TableDef{
		Name:      "log",
		HasTenant: hasTenant,
		TenantCol: logTen,
		Columns:   logCols,
		PK:        []int{off + 0},
		TagsCol:   -1,
		VCol:      -1,
		PadCol:    -1,
	}

	// 5. Table nb without a bitmap index: a PRIMARY KEY and a UNIQUE
	// constraint alone narrow its reads.
	nbCols, nbTen := addTenant([]ColumnDef{
		{Name: "id", Kind: sqltypes.Int64},
		{Name: "u", Kind: kU1, Nullable: true},
		{Name: "w", Kind: kZ, Nullable: true},
		{Name: "v", Kind: sqltypes.Int64},
		{Name: "pad", Kind: sqltypes.String},
	})
	nbTbl := &TableDef{
		Name:      "nb",
		HasTenant: hasTenant,
		TenantCol: nbTen,
		Columns:   nbCols,
		PK:        []int{off + 0},
		Uniques: []UniqueDef{
			{Name: "u_nb", Columns: []int{off + 1}},
		},
		TagsCol: -1,
		VCol:    off + 3,
		PadCol:  off + 4,
	}

	// Incoming links on p in table-creation order (p -> c_ref -> c_lead), matching
	// catalog.Table.IncomingLinks sorted by (Table ObjectID, Column ID).
	pTbl.Incoming = []IncomingLinkDef{
		{Table: "p", ColName: "mgr", ColPos: off + 1, KeyLeads: false},
		{Table: "c_ref", ColName: "parent", ColPos: off + 2, KeyLeads: false},
		{Table: "c_lead", ColName: "parent", ColPos: off + 0, KeyLeads: true},
	}

	return &Cluster{
		Seed:    seed,
		Mode:    mode,
		Tenants: tc,
		Tables: map[string]*TableDef{
			"p":      pTbl,
			"c_ref":  cRefTbl,
			"c_lead": cLeadTbl,
			"log":    logTbl,
			"nb":     nbTbl,
		},
		TableOrder: []string{"p", "c_ref", "c_lead", "log", "nb"},
	}
}

// TenantType is the tenant type of the tenant column tn.
const TenantType = "rg_tenant"

// CreateDDL returns the CREATE TYPE and CREATE TABLE statements in dependency order.
func (c *Cluster) CreateDDL() []string {
	out := make([]string, 0, len(c.TableOrder)+2)
	out = append(out, "CREATE TYPE p_id AS INT64", "CREATE TENANT TYPE IF NOT EXISTS "+TenantType+" AS STRING")
	for _, name := range c.TableOrder {
		out = append(out, c.Tables[name].CreateSQL())
	}
	return out
}

// DropDDL returns the DROP TABLE IF EXISTS and DROP TYPE IF EXISTS statements
// in reverse dependency order.
func (c *Cluster) DropDDL() []string {
	out := make([]string, 0, len(c.TableOrder)+1)
	for i := len(c.TableOrder) - 1; i >= 0; i-- {
		out = append(out, "DROP TABLE IF EXISTS "+c.TableOrder[i])
	}
	out = append(out, "DROP TYPE IF EXISTS p_id", "DROP TYPE IF EXISTS "+TenantType)
	return out
}

// TargetTenant returns the target tenant ID in ModeTenanted, or "" in ModeShared.
func (c *Cluster) TargetTenant() string {
	if c.Mode == ModeTenanted {
		return c.Tenants.Target
	}
	return ""
}

// AllTenants returns all tenants seeded in this cluster ([""] for ModeShared,
// Target + 5 adversarial neighbors for ModeTenanted).
func (c *Cluster) AllTenants() []string {
	if c.Mode == ModeShared {
		return []string{""}
	}
	return c.Tenants.All()
}

// SeedSQL is a tenant-scoped batch of INSERT statements used to populate a
// Cluster with gapped seed rows.
type SeedSQL struct {
	Tenant string
	SQLs   []string
}

// Seed generates deterministic gapped seed rows for the Cluster across all
// relevant tenants, returning both the populated ShadowDB (with exact RowIDs)
// and the SQL INSERT batches to execute against the server.
//
// Seed rows on p use gapped PKs (-10, 0, 10, 20, 30, 40, 50) so pagination
// windows of size 2 have multiple pages, self-REF chains of depth 2 exist
// (e.g. 20 -> 10 -> 0 -> NULL), at least one parent row (50) has zero
// incoming dependents (ready for checkNoLink DELETE/PK-move probes), and both
// NULL and non-NULL UNIQUE values exist.
func (c *Cluster) SeedDB() (*ShadowDB, []SeedSQL) {
	db := NewShadowDB(c)
	var batches []SeedSQL

	pTbl := c.Tables["p"]
	cRefTbl := c.Tables["c_ref"]
	cLeadTbl := c.Tables["c_lead"]

	pIDs := []int64{-10, 0, 10, 20, 30, 40, 50}
	// Self-REF chain: 0->NULL, 10->0, 20->10, 30->20, 40->NULL, -10->NULL, 50->NULL.
	// Row 50 is intentionally left unreferenced by p/c_ref/c_lead for checkNoLink probes.
	mgrOf := map[int64]Value{
		-10: NullVal(sqltypes.Int64),
		0:   NullVal(sqltypes.Int64),
		10:  IntVal(0),
		20:  IntVal(10),
		30:  IntVal(20),
		40:  NullVal(sqltypes.Int64),
		50:  NullVal(sqltypes.Int64),
	}

	makePad := func(i int) Value {
		// Variable-length pad so byte-cutoff tests see distinct row sizes.
		return StrVal(strings.Repeat(string(rune('a'+i%6)), 8+(i%4)*12))
	}

	for _, ten := range c.AllTenants() {
		var sqls []string
		// Keep identical logical keys across Target and all 5 neighbor tenants so
		// adversarial neighbor-tenant probes hit exact same keys in adjacent buckets/prefixes!
		tr := rand.New(rand.NewPCG(c.Seed+1001, 42))

		// Seed p rows.
		u1Domain := SeedDomains.Get(pTbl.Columns[pTbl.ColPos("u1")].Kind)
		u2Domain := SeedDomains.Get(pTbl.Columns[pTbl.ColPos("u2")].Kind)
		xDomain := SeedDomains.Get(pTbl.Columns[pTbl.ColPos("x")].Kind)
		yDomain := SeedDomains.Get(pTbl.Columns[pTbl.ColPos("y")].Kind)
		zDomain := SeedDomains.Get(pTbl.Columns[pTbl.ColPos("z")].Kind)

		for i, id := range pIDs {
			row := make([]Value, len(pTbl.Columns))
			if pTbl.HasTenant {
				row[pTbl.TenantCol] = StrVal(ten)
			}
			row[pTbl.ColPos("id")] = IntVal(id)
			row[pTbl.ColPos("mgr")] = mgrOf[id]
			// Mix NULL and gapped values on x, y, z with repeated values for tie-break testing.
			if i == 0 {
				row[pTbl.ColPos("x")] = NullVal(xDomain[0].Kind)
			} else {
				row[pTbl.ColPos("x")] = xDomain[(i-1)%len(xDomain)]
			}
			if i == 1 {
				row[pTbl.ColPos("y")] = NullVal(yDomain[0].Kind)
			} else {
				row[pTbl.ColPos("y")] = yDomain[i%len(yDomain)]
			}
			if i == 2 {
				row[pTbl.ColPos("z")] = NullVal(zDomain[0].Kind)
			} else {
				row[pTbl.ColPos("z")] = zDomain[(len(zDomain)-1)-(i%len(zDomain))]
			}
			// Unique u1: distinct non-NULL for rows 1..len(u1Domain), NULL for rows 0 and >len(u1Domain)
			// so multiple-NULL UNIQUE coexistence is seeded right from S0.
			if i >= 1 && i-1 < len(u1Domain) {
				row[pTbl.ColPos("u1")] = u1Domain[i-1]
			} else {
				row[pTbl.ColPos("u1")] = NullVal(u1Domain[0].Kind)
			}
			if i%2 == 0 {
				row[pTbl.ColPos("u2")] = NullVal(u2Domain[0].Kind)
			} else {
				row[pTbl.ColPos("u2")] = u2Domain[i%len(u2Domain)]
			}
			row[pTbl.ColPos("tags")] = randomTagArray(tr, TagDomain)
			row[pTbl.ColPos("v")] = IntVal(int64(i * 10))
			row[pTbl.ColPos("pad")] = makePad(i)

			if _, err := db.InsertRow(ten, "p", row); err != nil {
				panic(fmt.Sprintf("seed p row %d: %v", i, err))
			}
			sqls = append(sqls, pTbl.InsertSQL(row))
		}

		// Seed c_ref rows (composite PK (k0, k1), non-leading parent REF(p)).
		// Reference p rows 0, 10, 20, 30 and NULL (never 40 or 50, leaving 40/50
		// unreferenced by c_ref for REF unvisited & checkNoLink probes).
		k0Dom := SeedDomains.Get(cRefTbl.Columns[cRefTbl.ColPos("k0")].Kind)
		k1Dom := SeedDomains.Get(cRefTbl.Columns[cRefTbl.ColPos("k1")].Kind)
		cxDom := SeedDomains.Get(cRefTbl.Columns[cRefTbl.ColPos("x")].Kind)
		cyDom := SeedDomains.Get(cRefTbl.Columns[cRefTbl.ColPos("y")].Kind)
		cuDom := SeedDomains.Get(cRefTbl.Columns[cRefTbl.ColPos("u1")].Kind)
		parentChoices := []Value{NullVal(sqltypes.Int64), IntVal(0), IntVal(10), IntVal(20), IntVal(30), IntVal(10)}
		cIdx := 0
		for i0 := range min(3, len(k0Dom)) {
			for i1 := range min(2, len(k1Dom)) {
				row := make([]Value, len(cRefTbl.Columns))
				if cRefTbl.HasTenant {
					row[cRefTbl.TenantCol] = StrVal(ten)
				}
				row[cRefTbl.ColPos("k0")] = k0Dom[i0]
				row[cRefTbl.ColPos("k1")] = k1Dom[i1]
				row[cRefTbl.ColPos("parent")] = parentChoices[cIdx%len(parentChoices)]
				if cIdx == 0 {
					row[cRefTbl.ColPos("x")] = NullVal(cxDom[0].Kind)
				} else {
					row[cRefTbl.ColPos("x")] = cxDom[cIdx%len(cxDom)]
				}
				row[cRefTbl.ColPos("y")] = cyDom[(cIdx+1)%len(cyDom)]
				if cIdx < len(cuDom) {
					row[cRefTbl.ColPos("u1")] = cuDom[cIdx]
				} else {
					row[cRefTbl.ColPos("u1")] = NullVal(cuDom[0].Kind)
				}
				row[cRefTbl.ColPos("tags")] = randomTagArray(tr, TagDomain)
				row[cRefTbl.ColPos("v")] = IntVal(int64(cIdx * 5))
				row[cRefTbl.ColPos("pad")] = makePad(cIdx + 2)

				if _, err := db.InsertRow(ten, "c_ref", row); err != nil {
					panic(fmt.Sprintf("seed c_ref row %d: %v", cIdx, err))
				}
				sqls = append(sqls, cRefTbl.InsertSQL(row))
				cIdx++
			}
		}

		// Seed c_lead rows (PK-leading REF child: (parent, seq)).
		// Reference p rows 0, 10, 20 (leaving 30, 40, 50 free of c_lead rows).
		clXDom := SeedDomains.Get(cLeadTbl.Columns[cLeadTbl.ColPos("x")].Kind)
		leadSpecs := []struct {
			parent int64
			seq    int64
		}{
			{0, 10}, {0, 20}, {10, 10}, {20, 10},
		}
		for i, ls := range leadSpecs {
			row := make([]Value, len(cLeadTbl.Columns))
			if cLeadTbl.HasTenant {
				row[cLeadTbl.TenantCol] = StrVal(ten)
			}
			row[cLeadTbl.ColPos("parent")] = IntVal(ls.parent)
			row[cLeadTbl.ColPos("seq")] = IntVal(ls.seq)
			row[cLeadTbl.ColPos("x")] = clXDom[i%len(clXDom)]
			row[cLeadTbl.ColPos("v")] = IntVal(int64(i * 3))
			row[cLeadTbl.ColPos("pad")] = makePad(i + 4)

			if _, err := db.InsertRow(ten, "c_lead", row); err != nil {
				panic(fmt.Sprintf("seed c_lead row %d: %v", i, err))
			}
			sqls = append(sqls, cLeadTbl.InsertSQL(row))
		}

		// Seed nb rows: gapped keys, NULL and distinct UNIQUE values, and
		// NULL and repeated values of the unindexed w.
		nbTbl := c.Tables["nb"]
		nbUDom := SeedDomains.Get(nbTbl.Columns[nbTbl.ColPos("u")].Kind)
		nbWDom := SeedDomains.Get(nbTbl.Columns[nbTbl.ColPos("w")].Kind)
		for i, id := range []int64{-10, 0, 10, 20, 30} {
			row := make([]Value, len(nbTbl.Columns))
			if nbTbl.HasTenant {
				row[nbTbl.TenantCol] = StrVal(ten)
			}
			row[nbTbl.ColPos("id")] = IntVal(id)
			if i == 1 || i == 3 {
				row[nbTbl.ColPos("u")] = NullVal(nbUDom[0].Kind)
			} else {
				row[nbTbl.ColPos("u")] = nbUDom[i/2]
			}
			if i%2 == 0 {
				row[nbTbl.ColPos("w")] = nbWDom[(i/2)%2]
			} else {
				row[nbTbl.ColPos("w")] = NullVal(nbWDom[0].Kind)
			}
			row[nbTbl.ColPos("v")] = IntVal(int64(i * 7))
			row[nbTbl.ColPos("pad")] = makePad(i + 1)
			if _, err := db.InsertRow(ten, "nb", row); err != nil {
				panic(fmt.Sprintf("seed nb row %d: %v", i, err))
			}
			sqls = append(sqls, nbTbl.InsertSQL(row))
		}

		batches = append(batches, SeedSQL{Tenant: ten, SQLs: sqls})
	}
	return db, batches
}
