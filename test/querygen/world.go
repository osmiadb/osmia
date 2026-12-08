package querygen

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Rep identifies the physical storage representation rendered from a single
// World schema or QueryAST.
type Rep uint8

const (
	// RepIndexed renders tables with bitmap INDEXes, UNIQUE constraints,
	// REF links, and columnar .cpart INDEXes.
	RepIndexed Rep = iota
	// RepPlain renders twin tables with identical columns and rows but no
	// secondary indexes, unique constraints, or REF columns (INT64 in place
	// of REF).
	RepPlain
)

// StoreKind identifies which of OsmiaDB's three storage engines owns an object.
type StoreKind uint8

const (
	StoreKV StoreKind = iota
	StoreAppendOnly
	StoreStream
)

// WorldConfig configures an evolving 3-Store World.
type WorldConfig struct {
	// Tenants are the active tenant IDs distributed across data shards.
	// Defaults to AppendTenants when empty.
	Tenants []string
	// BaseTime is the deterministic starting timestamp for Append-Only rows.
	// Defaults to AppendDay when zero.
	BaseTime time.Time
}

// EvolveStep is one online ALTER TABLE schema evolution step applied to both
// representations, together with its human-readable label and target store.
type EvolveStep struct {
	Name       string
	Store      StoreKind
	Statements []Twin
}

// TxOverlayScript is a multi-statement intra-transaction script testing
// uncommitted read-your-own-writes across one or more stores.
type TxOverlayScript struct {
	Name   string
	Tenant string
	// Steps are executed sequentially inside one transaction.
	Steps []OverlayStep
	// ExpectErrorReason, when non-empty, expects the last step to fail with
	// this dberr reason on both Indexed and Plain (or Indexed only when
	// IndexedOnlyError is true, e.g. REF checkNoLink).
	ExpectErrorReason string
	IndexedOnlyError  bool
	// PaginatedCheck, when non-empty, runs forward and backward QueryPage
	// walks inside an interactive transaction over uncommitted writes.
	PaginatedCheck *PaginatedOverlayCheck
}

// OverlayStep is one statement in a TxOverlayScript.
type OverlayStep struct {
	Twin
	// VerifyResult asserts Indexed and Plain return identical counts/rows.
	VerifyResult bool
}

// PaginatedOverlayCheck describes an intra-Tx forward/backward pagination walk.
type PaginatedOverlayCheck struct {
	IndexedSQL string
	PlainSQL   string
	PageSize   uint32
}

// worldTable tracks the evolving schema state of one KV or Append-Only table
// inside World.
type worldTable struct {
	baseName     string
	store        StoreKind
	tenanted     bool
	refBase      string // base name of REF target table, or ""
	hasExtraCol  bool   // added via ADD COLUMN ... DEFAULT
	extraDropped bool   // dropped via DROP COLUMN
	widenedDec   bool   // DECIMAL(10,2) -> Nullable(DECIMAL(14,4))
	structPhase  int    // 0=initial, 1=ADD FIELD, 2=RENAME FIELD, 3=DROP FIELD
	genDropped   bool   // DROP EXPRESSION applied on g
	indexes      []string
	nextID       int64
	nextByTenant map[string]int64
}

func (t *worldTable) name(rep Rep) string {
	if rep == RepIndexed {
		return "wi_" + t.baseName
	}
	return "wp_" + t.baseName
}

func (t *worldTable) refName(rep Rep) string {
	if t.refBase == "" {
		return ""
	}
	if rep == RepIndexed {
		return "wi_" + t.refBase
	}
	return "wp_" + t.refBase
}

func (t *worldTable) allocID(tn string) int64 {
	if !t.tenanted {
		t.nextID++
		return t.nextID
	}
	if t.nextByTenant == nil {
		t.nextByTenant = map[string]int64{}
	}
	t.nextByTenant[tn]++
	return t.nextByTenant[tn]
}

// World models an evolving 3-Store database (KV shared + tenanted, Append-Only
// shared + tenanted, and Stream + Consumer + DLQ) across schema epochs.
type World struct {
	r        *rand.Rand
	tenants  []string
	baseTime time.Time
	epoch    int

	kvSharedOrgs   *worldTable
	kvSharedItems  *worldTable
	kvTenantOrgs   *worldTable
	kvTenantItems  *worldTable
	aoShared       *worldTable
	aoTenanted     *worldTable
	streamName     string
	consumerName   string
	evolveCursor   int
	overlayCounter int
}

// NewWorld constructs an evolving 3-Store World driven by r.
func NewWorld(r *rand.Rand, cfg WorldConfig) *World {
	tenants := slices.Clone(cfg.Tenants)
	if len(tenants) == 0 {
		tenants = slices.Clone(AppendTenants)
	}
	base := cfg.BaseTime
	if base.IsZero() {
		base = AppendDay
	}
	return &World{
		r:        r,
		tenants:  tenants,
		baseTime: base,
		kvSharedOrgs: &worldTable{
			baseName: "orgs",
			store:    StoreKV,
			indexes:  []string{"tier"},
		},
		kvSharedItems: &worldTable{
			baseName: "items",
			store:    StoreKV,
			refBase:  "orgs",
			indexes:  []string{"score", "city", "tags", "g"},
		},
		kvTenantOrgs: &worldTable{
			baseName: "t_orgs",
			store:    StoreKV,
			tenanted: true,
			indexes:  []string{"tier"},
		},
		kvTenantItems: &worldTable{
			baseName: "t_items",
			store:    StoreKV,
			tenanted: true,
			refBase:  "t_orgs",
			indexes:  []string{"score", "city", "tags", "g"},
		},
		aoShared: &worldTable{
			baseName: "ao_shared",
			store:    StoreAppendOnly,
			indexes:  []string{"k", "s", "g"},
		},
		aoTenanted: &worldTable{
			baseName: "ao_tenanted",
			store:    StoreAppendOnly,
			tenanted: true,
			indexes:  []string{"k", "s", "g"},
		},
		streamName:   "w_events",
		consumerName: "w_worker",
	}
}

// Tenants returns the configured tenant IDs of w.
func (w *World) Tenants() []string { return slices.Clone(w.tenants) }

// Epoch returns the current schema evolution epoch of w.
func (w *World) Epoch() int { return w.epoch }

// StreamName returns the stream name of w.
func (w *World) StreamName() string { return w.streamName }

// ConsumerName returns the consumer name of w.
func (w *World) ConsumerName() string { return w.consumerName }

// TableName returns the physical table name for baseName under rep.
func (w *World) TableName(baseName string, rep Rep) string {
	if rep == RepIndexed {
		return "wi_" + baseName
	}
	return "wp_" + baseName
}

// ZoneMapStrings returns the 63/64/65/96-byte boundary strings shared by
// Append-Only ZoneMap and Binary Fuse Filter tests.
func ZoneMapStrings() []string {
	return slices.Clone(appendStrings)
}

// CreateDDL returns the DDL Twin statements creating all 3-Store objects of w.
// Stream and Consumer DDL have empty Plain (shared across both representations).
func (w *World) CreateDDL() []Twin {
	var out []Twin
	createOrg := func(tb *worldTable) Twin {
		var idxDefs, plnDefs []string
		if tb.tenanted {
			idxDefs = append(idxDefs, "tn STRING")
			plnDefs = append(plnDefs, "tn STRING")
		}
		common := []string{"id INT64", "name STRING", "tier INT64"}
		idxDefs = append(idxDefs, common...)
		plnDefs = append(plnDefs, common...)
		if tb.tenanted {
			idxDefs = append(idxDefs, "TENANT KEY (tn)")
			plnDefs = append(plnDefs, "TENANT KEY (tn)")
		}
		idxDefs = append(idxDefs, "PRIMARY KEY (id)", "INDEX (tier)")
		plnDefs = append(plnDefs, "PRIMARY KEY (id)")
		return Twin{
			Indexed: fmt.Sprintf("CREATE TABLE %s (%s)", tb.name(RepIndexed), strings.Join(idxDefs, ", ")),
			Plain:   fmt.Sprintf("CREATE TABLE %s (%s)", tb.name(RepPlain), strings.Join(plnDefs, ", ")),
		}
	}
	createItems := func(tb *worldTable) Twin {
		var idxDefs, plnDefs []string
		if tb.tenanted {
			idxDefs = append(idxDefs, "tn STRING")
			plnDefs = append(plnDefs, "tn STRING")
		}
		common := []string{
			"id INT64",
			"code Nullable(STRING)",
			"score Nullable(INT64)",
			"amt Nullable(DECIMAL(10, 2))",
			"ratio Nullable(FLOAT64)",
			"city Nullable(STRING)",
			"tags Array(STRING)",
			"meta Struct(city STRING, rank Nullable(INT64))",
			"g Nullable(INT64) AS (CASE WHEN score IS NULL THEN NULL ELSE score * 2 + 1 END) STORED",
		}
		idxDefs = append(idxDefs, common...)
		plnDefs = append(plnDefs, common...)
		idxDefs = append(idxDefs, "org Nullable(INT64)")
		plnDefs = append(plnDefs, "org Nullable(INT64)")
		if tb.tenanted {
			idxDefs = append(idxDefs, "TENANT KEY (tn)")
			plnDefs = append(plnDefs, "TENANT KEY (tn)")
		}
		idxDefs = append(idxDefs,
			"PRIMARY KEY (id)",
			"UNIQUE (code)",
			"INDEX (score)",
			"INDEX (city)",
			"INDEX (tags)",
			"INDEX (g)",
			fmt.Sprintf("LINK org_link (org) TO %s", tb.refName(RepIndexed)),
		)
		plnDefs = append(plnDefs, "PRIMARY KEY (id)")
		return Twin{
			Indexed: fmt.Sprintf("CREATE TABLE %s (%s)", tb.name(RepIndexed), strings.Join(idxDefs, ", ")),
			Plain:   fmt.Sprintf("CREATE TABLE %s (%s)", tb.name(RepPlain), strings.Join(plnDefs, ", ")),
		}
	}
	createAO := func(tb *worldTable) Twin {
		var idxDefs, plnDefs []string
		if tb.tenanted {
			idxDefs = append(idxDefs, "tn STRING")
			plnDefs = append(plnDefs, "tn STRING")
		}
		common := []string{
			"at TIMESTAMP",
			"k INT64",
			"b Nullable(INT64)",
			"s Nullable(STRING)",
			"d Nullable(DECIMAL(10, 2))",
			"n INT64 DEFAULT 7",
			"g INT64 AS (k * 3 + 1) STORED",
		}
		idxDefs = append(idxDefs, common...)
		plnDefs = append(plnDefs, common...)
		if tb.tenanted {
			idxDefs = append(idxDefs, "TENANT KEY (tn)")
			plnDefs = append(plnDefs, "TENANT KEY (tn)")
		}
		idxDefs = append(idxDefs, "TIME INDEX (at)", "INDEX (k)", "INDEX (s)", "INDEX (g)")
		plnDefs = append(plnDefs, "TIME INDEX (at)")
		return Twin{
			Indexed: fmt.Sprintf("CREATE APPEND ONLY TABLE %s (%s)", tb.name(RepIndexed), strings.Join(idxDefs, ", ")),
			Plain:   fmt.Sprintf("CREATE APPEND ONLY TABLE %s (%s)", tb.name(RepPlain), strings.Join(plnDefs, ", ")),
		}
	}

	out = append(out,
		createOrg(w.kvSharedOrgs),
		createItems(w.kvSharedItems),
		createOrg(w.kvTenantOrgs),
		createItems(w.kvTenantItems),
		createAO(w.aoShared),
		createAO(w.aoTenanted),
		Twin{Indexed: fmt.Sprintf("CREATE STREAM %s", w.streamName)},
		Twin{Indexed: fmt.Sprintf("CREATE CONSUMER %s ON %s", w.consumerName, w.streamName)},
	)
	return out
}

// SeedShared returns initial shared-table (Shard 0) KV, Append-Only, and
// NoTenant Stream statements.
func (w *World) SeedShared() []Twin {
	var out []Twin
	out = append(out, w.insertOrgs(w.kvSharedOrgs, "", 3)...)
	out = append(out, w.insertItems(w.kvSharedItems, "", 6, 3)...)
	out = append(out, w.insertAO(w.aoShared, "", 12)...)
	out = append(out,
		Twin{Indexed: fmt.Sprintf("EMIT INTO %s TYPE 'shared_now_1' PAYLOAD X'01'", w.streamName)},
		Twin{Indexed: fmt.Sprintf("EMIT INTO %s TYPE 'shared_now_2' PAYLOAD X'02'", w.streamName)},
		Twin{Indexed: fmt.Sprintf("EMIT INTO %s TYPE 'shared_sched_1' PAYLOAD X'03' VISIBLE AFTER INTERVAL '1 hour' NAMED 'sh_n1'", w.streamName)},
		Twin{Indexed: fmt.Sprintf("EMIT INTO %s TYPE 'shared_sched_2' PAYLOAD X'04' VISIBLE AFTER INTERVAL '2 hours' NAMED 'sh_n2'", w.streamName)},
	)
	return out
}

// SeedTenant returns initial tenant-scoped KV, Append-Only, and Stream
// statements for tn.
func (w *World) SeedTenant(tn string) []Twin {
	var out []Twin
	out = append(out, w.insertOrgs(w.kvTenantOrgs, tn, 3)...)
	out = append(out, w.insertItems(w.kvTenantItems, tn, 5, 3)...)
	out = append(out, w.insertAO(w.aoTenanted, tn, 10)...)
	out = append(out,
		Twin{Indexed: fmt.Sprintf("EMIT INTO %s TYPE 'tn_now_%s_1' PAYLOAD X'11'", w.streamName, tn)},
		Twin{Indexed: fmt.Sprintf("EMIT INTO %s TYPE 'tn_sched_%s_1' PAYLOAD X'12' VISIBLE AFTER INTERVAL '1 hour' NAMED 'tn_n_%s'", w.streamName, tn, tn)},
	)
	return out
}

// EpochInsert returns new-generation rows for KV and Append-Only tables after
// schema evolution (omitting DEFAULT-added columns on half of rows so both
// OriginDefault and explicit values coexist across generations).
func (w *World) EpochInsert(tn string) []Twin {
	if tn == "" {
		return append(
			w.insertItems(w.kvSharedItems, "", 3, int(w.kvSharedOrgs.nextID)),
			w.insertAO(w.aoShared, "", 6)...,
		)
	}
	orgMax := int(w.kvTenantOrgs.nextByTenant[tn])
	if orgMax < 1 {
		orgMax = 1
	}
	return append(
		w.insertItems(w.kvTenantItems, tn, 3, orgMax),
		w.insertAO(w.aoTenanted, tn, 6)...,
	)
}

func (w *World) insertOrgs(tb *worldTable, tn string, count int) []Twin {
	var rows []string
	for range count {
		id := tb.allocID(tn)
		tier := int64(1 + w.r.IntN(3))
		name := fmt.Sprintf("org_%s_%d", tn, id)
		if tb.tenanted {
			rows = append(rows, fmt.Sprintf("('%s', %d, '%s', %d)", tn, id, name, tier))
		} else {
			rows = append(rows, fmt.Sprintf("(%d, '%s', %d)", id, name, tier))
		}
	}
	cols := "id, name, tier"
	if tb.tenanted {
		cols = "tn, id, name, tier"
	}
	vals := strings.Join(rows, ", ")
	return []Twin{{
		Indexed: fmt.Sprintf("INSERT INTO %s (%s) VALUES %s", tb.name(RepIndexed), cols, vals),
		Plain:   fmt.Sprintf("INSERT INTO %s (%s) VALUES %s", tb.name(RepPlain), cols, vals),
	}}
}

var (
	worldCities = []string{"NULL", "'Tokyo'", "'Osaka'", "'Kyoto'", "'Sapporo'"}
	worldTags   = []string{"ARRAY[]", "ARRAY['x']", "ARRAY['x', 'y']", "ARRAY['y', 'z']"}
	worldDecs   = []string{"NULL", "-1.50", "0.00", "1.00", "2.25"}
	worldFloats = []string{"NULL", "-1.5e0", "-0.0e0", "0e0", "2.5e0"}
)

func (w *World) insertItems(tb *worldTable, tn string, count, orgMax int) []Twin {
	cols := []string{}
	if tb.tenanted {
		cols = append(cols, "tn")
	}
	cols = append(cols, "id", "code", "score", "amt", "ratio", "city", "tags", "meta", "org")
	if tb.hasExtraCol && !tb.extraDropped && w.r.IntN(2) == 0 {
		cols = append(cols, "extra_gen")
	}
	writeExtra := slices.Contains(cols, "extra_gen")

	var rows []string
	for range count {
		id := tb.allocID(tn)
		code := "NULL"
		if w.r.IntN(4) > 0 {
			code = fmt.Sprintf("'c_%s_%d'", tn, id)
		}
		score := "NULL"
		if w.r.IntN(4) > 0 {
			score = strconv.Itoa(w.r.IntN(6) - 1)
		}
		amt := worldDecs[w.r.IntN(len(worldDecs))]
		ratio := worldFloats[w.r.IntN(len(worldFloats))]
		city := worldCities[w.r.IntN(len(worldCities))]
		tags := worldTags[w.r.IntN(len(worldTags))]
		mCity := "'Tokyo'"
		if city != "NULL" {
			mCity = city
		}
		mRank := "NULL"
		if w.r.IntN(3) > 0 {
			mRank = strconv.Itoa(w.r.IntN(5))
		}
		var meta string
		switch tb.structPhase {
		case 1, 2:
			meta = fmt.Sprintf("STRUCT(%s, %s, 'zip_%d')", mCity, mRank, id)
		default:
			meta = fmt.Sprintf("STRUCT(%s, %s)", mCity, mRank)
		}
		org := "NULL"
		if orgMax > 0 && w.r.IntN(4) > 0 {
			org = strconv.Itoa(1 + w.r.IntN(orgMax))
		}
		vals := []string{}
		if tb.tenanted {
			vals = append(vals, "'"+tn+"'")
		}
		vals = append(vals, strconv.FormatInt(id, 10), code, score, amt, ratio, city, tags, meta, org)
		if writeExtra {
			vals = append(vals, strconv.Itoa(100+w.r.IntN(50)))
		}
		rows = append(rows, "("+strings.Join(vals, ", ")+")")
	}
	colList := strings.Join(cols, ", ")
	valList := strings.Join(rows, ", ")
	return []Twin{{
		Indexed: fmt.Sprintf("INSERT INTO %s (%s) VALUES %s", tb.name(RepIndexed), colList, valList),
		Plain:   fmt.Sprintf("INSERT INTO %s (%s) VALUES %s", tb.name(RepPlain), colList, valList),
	}}
}

func (w *World) insertAO(tb *worldTable, tn string, count int) []Twin {
	cols := []string{}
	if tb.tenanted {
		cols = append(cols, "tn")
	}
	cols = append(cols, "at", "k", "b", "s", "d")
	includeN := w.r.IntN(2) == 0
	if includeN {
		cols = append(cols, "n")
	}
	writeExtra := tb.hasExtraCol && !tb.extraDropped && w.r.IntN(2) == 0
	if writeExtra {
		cols = append(cols, "extra_gen")
	}
	var rows []string
	for i := range count {
		dayOff := time.Duration(i%AppendDays) * 24 * time.Hour
		atOff := atOffsets[w.r.IntN(len(atOffsets))]
		at := timeConst(w.baseTime.Add(dayOff + atOff))
		k := strconv.Itoa(w.r.IntN(7) - 2)
		b := "NULL"
		if w.r.IntN(4) > 0 {
			b = strconv.Itoa(w.r.IntN(10))
		}
		// Ensure ZoneMap 63/64/65/96-byte boundary strings appear frequently.
		s := "NULL"
		if w.r.IntN(5) > 0 {
			s = appendStrings[(i+w.r.IntN(len(appendStrings)))%len(appendStrings)]
		}
		d := worldDecs[w.r.IntN(len(worldDecs))]
		vals := []string{}
		if tb.tenanted {
			vals = append(vals, "'"+tn+"'")
		}
		vals = append(vals, at, k, b, s, d)
		if includeN {
			vals = append(vals, strconv.Itoa(1+w.r.IntN(9)))
		}
		if writeExtra {
			vals = append(vals, strconv.Itoa(200+w.r.IntN(20)))
		}
		rows = append(rows, "("+strings.Join(vals, ", ")+")")
	}
	colList := strings.Join(cols, ", ")
	valList := strings.Join(rows, ", ")
	return []Twin{{
		Indexed: fmt.Sprintf("INSERT INTO %s (%s) VALUES %s", tb.name(RepIndexed), colList, valList),
		Plain:   fmt.Sprintf("INSERT INTO %s (%s) VALUES %s", tb.name(RepPlain), colList, valList),
	}}
}

// NextEvolution returns the next online ALTER TABLE evolution step across KV
// and Append-Only tables, updating w's tracked schema state. It returns
// ok=false after all 8 evolution steps have been emitted.
func (w *World) NextEvolution() (EvolveStep, bool) {
	alterBoth := func(tb *worldTable, clause string) Twin {
		return Twin{
			Indexed: fmt.Sprintf("ALTER TABLE %s %s", tb.name(RepIndexed), clause),
			Plain:   fmt.Sprintf("ALTER TABLE %s %s", tb.name(RepPlain), clause),
		}
	}
	step := w.evolveCursor
	w.evolveCursor++
	w.epoch++
	switch step {
	case 0:
		// ADD COLUMN ... DEFAULT (tests OriginDefault on pre-existing rows).
		w.kvSharedItems.hasExtraCol = true
		w.kvTenantItems.hasExtraCol = true
		w.aoShared.hasExtraCol = true
		w.aoTenanted.hasExtraCol = true
		return EvolveStep{
			Name:  "ADD_COLUMN_DEFAULT_OriginDefault",
			Store: StoreKV,
			Statements: []Twin{
				alterBoth(w.kvSharedItems, "ADD COLUMN extra_gen INT64 DEFAULT 42"),
				alterBoth(w.kvTenantItems, "ADD COLUMN extra_gen INT64 DEFAULT 42"),
				alterBoth(w.aoShared, "ADD COLUMN extra_gen INT64 DEFAULT 99"),
				alterBoth(w.aoTenanted, "ADD COLUMN extra_gen INT64 DEFAULT 99"),
			},
		}, true
	case 1:
		// Type widening on DECIMAL(10, 2) -> Nullable(DECIMAL(18, 2)).
		w.kvSharedItems.widenedDec = true
		w.kvTenantItems.widenedDec = true
		w.aoShared.widenedDec = true
		w.aoTenanted.widenedDec = true
		return EvolveStep{
			Name:  "WIDEN_DECIMAL_TYPE",
			Store: StoreKV,
			Statements: []Twin{
				alterBoth(w.kvSharedItems, "ALTER COLUMN amt SET DATA TYPE Nullable(DECIMAL(18, 2))"),
				alterBoth(w.kvTenantItems, "ALTER COLUMN amt SET DATA TYPE Nullable(DECIMAL(18, 2))"),
				alterBoth(w.aoShared, "ALTER COLUMN d SET DATA TYPE Nullable(DECIMAL(18, 2))"),
				alterBoth(w.aoTenanted, "ALTER COLUMN d SET DATA TYPE Nullable(DECIMAL(18, 2))"),
			},
		}, true
	case 2:
		// Struct ADD FIELD.
		w.kvSharedItems.structPhase = 1
		w.kvTenantItems.structPhase = 1
		return EvolveStep{
			Name:  "STRUCT_ADD_FIELD",
			Store: StoreKV,
			Statements: []Twin{
				alterBoth(w.kvSharedItems, "ALTER COLUMN meta ADD FIELD zip Nullable(STRING)"),
				alterBoth(w.kvTenantItems, "ALTER COLUMN meta ADD FIELD zip Nullable(STRING)"),
			},
		}, true
	case 3:
		// Struct RENAME FIELD.
		w.kvSharedItems.structPhase = 2
		w.kvTenantItems.structPhase = 2
		return EvolveStep{
			Name:  "STRUCT_RENAME_FIELD",
			Store: StoreKV,
			Statements: []Twin{
				alterBoth(w.kvSharedItems, "ALTER COLUMN meta RENAME FIELD zip TO postal"),
				alterBoth(w.kvTenantItems, "ALTER COLUMN meta RENAME FIELD zip TO postal"),
			},
		}, true
	case 4:
		// Struct DROP FIELD.
		w.kvSharedItems.structPhase = 3
		w.kvTenantItems.structPhase = 3
		return EvolveStep{
			Name:  "STRUCT_DROP_FIELD",
			Store: StoreKV,
			Statements: []Twin{
				alterBoth(w.kvSharedItems, "ALTER COLUMN meta DROP FIELD postal"),
				alterBoth(w.kvTenantItems, "ALTER COLUMN meta DROP FIELD postal"),
			},
		}, true
	case 5:
		// DROP EXPRESSION on STORED generated column g of KV tables.
		w.kvSharedItems.genDropped = true
		w.kvTenantItems.genDropped = true
		return EvolveStep{
			Name:  "DROP_EXPRESSION_STORED",
			Store: StoreKV,
			Statements: []Twin{
				alterBoth(w.kvSharedItems, "ALTER COLUMN g DROP EXPRESSION"),
				alterBoth(w.kvTenantItems, "ALTER COLUMN g DROP EXPRESSION"),
			},
		}, true
	case 6:
		// DROP COLUMN on extra_gen.
		w.kvSharedItems.extraDropped = true
		w.kvTenantItems.extraDropped = true
		w.aoShared.extraDropped = true
		w.aoTenanted.extraDropped = true
		return EvolveStep{
			Name:  "DROP_COLUMN",
			Store: StoreAppendOnly,
			Statements: []Twin{
				alterBoth(w.kvSharedItems, "DROP COLUMN extra_gen"),
				alterBoth(w.kvTenantItems, "DROP COLUMN extra_gen"),
				alterBoth(w.aoShared, "DROP COLUMN extra_gen"),
				alterBoth(w.aoTenanted, "DROP COLUMN extra_gen"),
			},
		}, true
	case 7:
		// DROP INDEX on every remaining index of orgs (dropping the last INDEX
		// clears RowIdMap) and one index on items/append-only.
		w.kvSharedOrgs.indexes = nil
		w.kvTenantOrgs.indexes = nil
		w.kvSharedItems.indexes = slices.DeleteFunc(w.kvSharedItems.indexes, func(s string) bool { return s == "g" })
		w.aoShared.indexes = slices.DeleteFunc(w.aoShared.indexes, func(s string) bool { return s == "g" })
		return EvolveStep{
			Name:  "DROP_LAST_INDEX_CLEAR_ROWIDMAP",
			Store: StoreKV,
			Statements: []Twin{
				{Indexed: fmt.Sprintf("ALTER TABLE %s DROP INDEX (tier)", w.kvSharedOrgs.name(RepIndexed))},
				{Indexed: fmt.Sprintf("ALTER TABLE %s DROP INDEX (tier)", w.kvTenantOrgs.name(RepIndexed))},
				{Indexed: fmt.Sprintf("ALTER TABLE %s DROP INDEX (g)", w.kvSharedItems.name(RepIndexed))},
				{Indexed: fmt.Sprintf("ALTER TABLE %s DROP INDEX (g)", w.aoShared.name(RepIndexed))},
			},
		}, true
	default:
		w.epoch--
		return EvolveStep{}, false
	}
}

// TxOverlayScripts returns the 6 targeted intra-Tx uncommitted overlay scripts
// covering all 3 stores (for shared tables when tn == "", or tenant tables when
// tn != "").
func (w *World) TxOverlayScripts(tn string) []TxOverlayScript {
	w.overlayCounter++
	seq := w.overlayCounter
	orgs := w.kvSharedOrgs
	items := w.kvSharedItems
	ao := w.aoShared
	if tn != "" {
		orgs = w.kvTenantOrgs
		items = w.kvTenantItems
		ao = w.aoTenanted
	}

	orgI, orgP := orgs.name(RepIndexed), orgs.name(RepPlain)
	itemI, itemP := items.name(RepIndexed), items.name(RepPlain)
	aoI, aoP := ao.name(RepIndexed), ao.name(RepPlain)

	tnCol, tnVal := "", ""
	if tn != "" {
		tnCol = "tn, "
		tnVal = fmt.Sprintf("'%s', ", tn)
	}
	metaVal := "STRUCT('Tokyo', 1)"
	if items.structPhase == 1 || items.structPhase == 2 {
		metaVal = "STRUCT('Tokyo', 1, 'z')"
	}

	pkBase := int64(50000 + seq*100)
	pkMid := pkBase + 1
	pkEnd := pkBase + 2

	sameTS := timeConst(w.baseTime.Add(12 * time.Hour))
	sameTS2 := timeConst(w.baseTime.Add(12*time.Hour + time.Minute))

	var scripts []TxOverlayScript

	// 1. PK-moving UPDATE chain (exercises write.origin + bitmap/unique move).
	scripts = append(scripts, TxOverlayScript{
		Name:   "pk_moving_update_chain",
		Tenant: tn,
		Steps: []OverlayStep{
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("INSERT INTO %s (%sid, code, score, city, tags, meta, org) VALUES (%s%d, 'mv_%d', 10, 'Tokyo', ARRAY['a'], %s, 1)", itemI, tnCol, tnVal, pkBase, seq, metaVal),
					Plain:   fmt.Sprintf("INSERT INTO %s (%sid, code, score, city, tags, meta, org) VALUES (%s%d, 'mv_%d', 10, 'Tokyo', ARRAY['a'], %s, 1)", itemP, tnCol, tnVal, pkBase, seq, metaVal),
				},
				VerifyResult: true,
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("UPDATE %s SET id = %d, score = 20, city = 'Osaka', tags = ARRAY['b'] WHERE id = %d RETURNING id, score, city", itemI, pkMid, pkBase),
					Plain:   fmt.Sprintf("UPDATE %s SET id = %d, score = 20, city = 'Osaka', tags = ARRAY['b'] WHERE id = %d RETURNING id, score, city", itemP, pkMid, pkBase),
				},
				VerifyResult: true,
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("UPDATE %s SET id = %d, score = 30, city = 'Kyoto' WHERE id = %d RETURNING id, score, city", itemI, pkEnd, pkMid),
					Plain:   fmt.Sprintf("UPDATE %s SET id = %d, score = 30, city = 'Kyoto' WHERE id = %d RETURNING id, score, city", itemP, pkEnd, pkMid),
				},
				VerifyResult: true,
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("SELECT id, code, score, city FROM %s WHERE id IN (%d, %d, %d) ORDER BY id", itemI, pkBase, pkMid, pkEnd),
					Plain:   fmt.Sprintf("SELECT id, code, score, city FROM %s WHERE id IN (%d, %d, %d) ORDER BY id", itemP, pkBase, pkMid, pkEnd),
					Ordered: true,
				},
				VerifyResult: true,
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("SELECT id, score FROM %s WHERE city = 'Kyoto' AND has(tags, 'b') ORDER BY id", itemI),
					Plain:   fmt.Sprintf("SELECT id, score FROM %s WHERE city = 'Kyoto' AND has(tags, 'b') ORDER BY id", itemP),
					Ordered: true,
				},
				VerifyResult: true,
			},
		},
	})

	// 2. ON CONFLICT (<uniqueCols>) DO UPDATE & DO NOTHING over uncommitted writes.
	ucBase := pkBase + 20
	scripts = append(scripts, TxOverlayScript{
		Name:   "on_conflict_unique_cols_overlay",
		Tenant: tn,
		Steps: []OverlayStep{
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("INSERT INTO %s (%sid, code, score, city, tags, meta, org) VALUES (%s%d, 'uc_%d', 5, 'Tokyo', ARRAY['u'], %s, 1)", itemI, tnCol, tnVal, ucBase, seq, metaVal),
					Plain:   fmt.Sprintf("INSERT INTO %s (%sid, code, score, city, tags, meta, org) VALUES (%s%d, 'uc_%d', 5, 'Tokyo', ARRAY['u'], %s, 1)", itemP, tnCol, tnVal, ucBase, seq, metaVal),
				},
				VerifyResult: true,
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("INSERT INTO %s (%sid, code, score, city, tags, meta, org) VALUES (%s%d, 'uc_%d', 77, 'Osaka', ARRAY['u2'], %s, 1) ON CONFLICT (code) DO UPDATE SET score = excluded.score, city = excluded.city RETURNING id, code, score, city", itemI, tnCol, tnVal, ucBase+1, seq, metaVal),
					Plain:   fmt.Sprintf("UPDATE %s SET score = 77, city = 'Osaka' WHERE code = 'uc_%d' RETURNING id, code, score, city", itemP, seq),
				},
				VerifyResult: true,
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("INSERT INTO %s (%sid, code, score, city, tags, meta, org) VALUES (%s%d, 'uc_%d', 99, 'Kyoto', ARRAY['u3'], %s, 1) ON CONFLICT (code) DO NOTHING RETURNING id", itemI, tnCol, tnVal, ucBase+2, seq, metaVal),
					Plain:   fmt.Sprintf("SELECT id FROM %s WHERE id = -999999", itemP),
				},
				VerifyResult: true,
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("SELECT id, code, score, city FROM %s WHERE code = 'uc_%d' ORDER BY id", itemI, seq),
					Plain:   fmt.Sprintf("SELECT id, code, score, city FROM %s WHERE code = 'uc_%d' ORDER BY id", itemP, seq),
					Ordered: true,
				},
				VerifyResult: true,
			},
		},
	})

	// 3a. Uncommitted REF add before parent DELETE -> must fail checkNoLink on Indexed.
	refOrgID := pkBase + 40
	refChildID := pkBase + 41
	scripts = append(scripts, TxOverlayScript{
		Name:              "uncommitted_ref_blocks_parent_delete",
		Tenant:            tn,
		ExpectErrorReason: "DEPENDENTS_EXIST",
		IndexedOnlyError:  true,
		Steps: []OverlayStep{
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("INSERT INTO %s (%sid, name, tier) VALUES (%s%d, 'tmp_org', 1)", orgI, tnCol, tnVal, refOrgID),
					Plain:   fmt.Sprintf("INSERT INTO %s (%sid, name, tier) VALUES (%s%d, 'tmp_org', 1)", orgP, tnCol, tnVal, refOrgID),
				},
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("INSERT INTO %s (%sid, code, score, city, tags, meta, org) VALUES (%s%d, 'rf_%d', 1, 'Tokyo', ARRAY[], %s, %d)", itemI, tnCol, tnVal, refChildID, seq, metaVal, refOrgID),
					Plain:   fmt.Sprintf("INSERT INTO %s (%sid, code, score, city, tags, meta, org) VALUES (%s%d, 'rf_%d', 1, 'Tokyo', ARRAY[], %s, %d)", itemP, tnCol, tnVal, refChildID, seq, metaVal, refOrgID),
				},
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("DELETE FROM %s WHERE id = %d", orgI, refOrgID),
					Plain:   fmt.Sprintf("DELETE FROM %s WHERE id = %d", orgP, refOrgID),
				},
			},
		},
	})

	// 3b. Uncommitted REF add + remove before parent DELETE -> must succeed!
	refOrg2 := pkBase + 45
	refChild2 := pkBase + 46
	scripts = append(scripts, TxOverlayScript{
		Name:   "uncommitted_ref_add_then_remove_allows_parent_delete",
		Tenant: tn,
		Steps: []OverlayStep{
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("INSERT INTO %s (%sid, name, tier) VALUES (%s%d, 'tmp_org2', 2)", orgI, tnCol, tnVal, refOrg2),
					Plain:   fmt.Sprintf("INSERT INTO %s (%sid, name, tier) VALUES (%s%d, 'tmp_org2', 2)", orgP, tnCol, tnVal, refOrg2),
				},
				VerifyResult: true,
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("INSERT INTO %s (%sid, code, score, city, tags, meta, org) VALUES (%s%d, 'rf2_%d', 2, 'Tokyo', ARRAY[], %s, %d)", itemI, tnCol, tnVal, refChild2, seq, metaVal, refOrg2),
					Plain:   fmt.Sprintf("INSERT INTO %s (%sid, code, score, city, tags, meta, org) VALUES (%s%d, 'rf2_%d', 2, 'Tokyo', ARRAY[], %s, %d)", itemP, tnCol, tnVal, refChild2, seq, metaVal, refOrg2),
				},
				VerifyResult: true,
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("UPDATE %s SET org = NULL WHERE id = %d", itemI, refChild2),
					Plain:   fmt.Sprintf("UPDATE %s SET org = NULL WHERE id = %d", itemP, refChild2),
				},
				VerifyResult: true,
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("DELETE FROM %s WHERE id = %d RETURNING id", orgI, refOrg2),
					Plain:   fmt.Sprintf("DELETE FROM %s WHERE id = %d RETURNING id", orgP, refOrg2),
				},
				VerifyResult: true,
			},
		},
	})

	// 4. Same-timestamp Columnar ownMerge forward & backward pagination overlay.
	scripts = append(scripts, TxOverlayScript{
		Name:   "columnar_same_ts_ownmerge_pagination",
		Tenant: tn,
		Steps: []OverlayStep{
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("INSERT INTO %s (%sat, k, b, s) VALUES (%s%s, 1, 10, 'own_1'), (%s%s, 2, 20, 'own_2'), (%s%s, 3, 30, 'own_3')", aoI, tnCol, tnVal, sameTS, tnVal, sameTS, tnVal, sameTS2),
					Plain:   fmt.Sprintf("INSERT INTO %s (%sat, k, b, s) VALUES (%s%s, 1, 10, 'own_1'), (%s%s, 2, 20, 'own_2'), (%s%s, 3, 30, 'own_3')", aoP, tnCol, tnVal, sameTS, tnVal, sameTS, tnVal, sameTS2),
				},
				VerifyResult: true,
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("SELECT at, k, s FROM %s WHERE at >= %s AND at <= %s ORDER BY at ASC", aoI, sameTS, sameTS2),
					Plain:   fmt.Sprintf("SELECT at, k, s FROM %s WHERE at >= %s AND at <= %s ORDER BY at ASC", aoP, sameTS, sameTS2),
					Ordered: true,
				},
				VerifyResult: true,
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("SELECT at, k, s FROM %s WHERE at >= %s AND at <= %s ORDER BY at DESC", aoI, sameTS, sameTS2),
					Plain:   fmt.Sprintf("SELECT at, k, s FROM %s WHERE at >= %s AND at <= %s ORDER BY at DESC", aoP, sameTS, sameTS2),
					Ordered: true,
				},
				VerifyResult: true,
			},
		},
		PaginatedCheck: &PaginatedOverlayCheck{
			IndexedSQL: fmt.Sprintf("SELECT at, k, s FROM %s WHERE at >= %s AND at <= %s ORDER BY at ASC", aoI, sameTS, sameTS2),
			PlainSQL:   fmt.Sprintf("SELECT at, k, s FROM %s WHERE at >= %s AND at <= %s ORDER BY at ASC", aoP, sameTS, sameTS2),
			PageSize:   2,
		},
	})

	// 5. TRUNCATE + re-insert within one transaction (Columnar + KV items).
	truncID := pkBase + 60
	scripts = append(scripts, TxOverlayScript{
		Name:   "truncate_and_reinsert_overlay",
		Tenant: tn,
		Steps: []OverlayStep{
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("TRUNCATE TABLE %s", aoI),
					Plain:   fmt.Sprintf("TRUNCATE TABLE %s", aoP),
				},
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("INSERT INTO %s (%sat, k, b, s) VALUES (%s%s, 4, 44, 'post_trunc')", aoI, tnCol, tnVal, sameTS),
					Plain:   fmt.Sprintf("INSERT INTO %s (%sat, k, b, s) VALUES (%s%s, 4, 44, 'post_trunc')", aoP, tnCol, tnVal, sameTS),
				},
				VerifyResult: true,
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("SELECT count(*), min(s) FROM %s", aoI),
					Plain:   fmt.Sprintf("SELECT count(*), min(s) FROM %s", aoP),
					Ordered: true,
				},
				VerifyResult: true,
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("TRUNCATE TABLE %s", itemI),
					Plain:   fmt.Sprintf("TRUNCATE TABLE %s", itemP),
				},
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("INSERT INTO %s (%sid, code, score, city, tags, meta, org) VALUES (%s%d, 'pt_%d', 12, 'Tokyo', ARRAY['pt'], %s, 1)", itemI, tnCol, tnVal, truncID, seq, metaVal),
					Plain:   fmt.Sprintf("INSERT INTO %s (%sid, code, score, city, tags, meta, org) VALUES (%s%d, 'pt_%d', 12, 'Tokyo', ARRAY['pt'], %s, 1)", itemP, tnCol, tnVal, truncID, seq, metaVal),
				},
				VerifyResult: true,
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("SELECT id, code, score FROM %s ORDER BY id", itemI),
					Plain:   fmt.Sprintf("SELECT id, code, score FROM %s ORDER BY id", itemP),
					Ordered: true,
				},
				VerifyResult: true,
			},
		},
	})

	// 6. Stream NAMED / ON CONFLICT IGNORE / CANCEL / receipt deduplication overlay.
	nm := fmt.Sprintf("ov_%s_%d", tn, seq)
	scripts = append(scripts, TxOverlayScript{
		Name:   "stream_named_cancel_dedup_overlay",
		Tenant: tn,
		Steps: []OverlayStep{
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("EMIT INTO %s TYPE 'ov_a' PAYLOAD X'aa' VISIBLE AFTER INTERVAL '1 hour' NAMED '%s' RETURNING receipt", w.streamName, nm),
				},
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("EMIT INTO %s TYPE 'ov_b' PAYLOAD X'bb' VISIBLE AFTER INTERVAL '1 hour' NAMED '%s' ON CONFLICT IGNORE RETURNING receipt", w.streamName, nm),
				},
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("CANCEL FROM %s NAMED '%s'", w.streamName, nm),
				},
			},
			{
				Twin: Twin{
					Indexed: fmt.Sprintf("EMIT INTO %s TYPE 'ov_c' PAYLOAD X'cc' VISIBLE AFTER INTERVAL '1 hour' NAMED '%s' RETURNING receipt", w.streamName, nm),
				},
			},
		},
	})

	return scripts
}
