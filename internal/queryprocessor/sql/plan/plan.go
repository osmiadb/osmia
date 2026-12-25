// Package plan is the stage of SQL between bind and the executor. It takes a
// bound statement, and returns its plan: the key and the range of each read,
// and what the executor does with the rows.
//
// A plan is a function of the bound statement, so it depends only on the
// text of the statement, the catalog, and the kinds of the values of the
// parameters. It holds no value of a parameter: the executor evaluates the
// ends of each range with them. So a statement reads the same key and the
// same columns of a range in every run on the same catalog, and Reads gives
// them before the statement runs.
//
// The plan of a query is a tree of nodes, and each kind of node is a type
// that implements Node. The executor runs the nodes, and Reads walks the
// same nodes: a Scan is the one place that holds the table, the key, and
// the range of a read, for both.
//
// The plan of a query takes the clauses in one order, in query. The step of
// each clause is in the file of its area:
//
//   - query.go: the order of the steps, ORDER BY, LIMIT, and the items of
//     the SELECT.
//   - from.go: the items of FROM, their joins, and WHERE. source dispatches
//     each kind of FROM source at compile time via bind.SourceHandlers and
//     bind.MatchSource.
//   - scan.go: the scan of a table and its read/range types.
//     scan_select.go chooses the access path across key ranges and bitmap
//     plans, scan_keys.go derives the ranges of a primary key or a UNIQUE
//     key, scan_bitmap_lower.go lowers expressions to bitmap predicates,
//     scan_bitmap_fold.go folds composite key prefixes and merges sibling
//     ranges, scan_bitmap_query.go inspects bitmap predicates, scan_link.go
//     plans cross-link predicates and cross-link ORDER BY hops,
//     scan_order.go owns the canonical key-order and pagination eligibility
//     contract, and scan_reads.go attaches deduplicated EXPLAIN/OCC reads.
//   - cover.go: the columns that a scan gives.
//   - stream.go: the scan of a Stream, and the choice of its index and
//     range.
//   - tenant_range.go: the tenants that a read of every tenant reads.
//   - group.go: GROUP BY and HAVING. distinct.go: DISTINCT.
//   - union.go: UNION.
//   - node.go: the nodes that no area owns.
//
// Invariants of the planned representation:
//
//   - plan is the final stage that inspects *bind.Expr, *bind.Query,
//     bind.Nested, *bind.BoundSubquery, bind.SemiJoin, and bind.OrderSwitch.
//   - Finished plans retain only bind.EvalExpr, opt.Val[bind.EvalExpr],
//     bind.SubqueryRef, bind.PathRef, bind.SemiJoinID, bind.SemiJoinRef,
//     *bind.Path, and precomputed planner metadata (including Scan
//     column-dependency tables).
//   - Build-only state (such as raw Project items and SubqueryMeta) lives in
//     the builder local to Build and is never stored on finished Plan structs.
//   - Every production Node type has one field in NodeHandlers and one case in
//     MatchNode (walk.go).
package plan

import (
	"cmp"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// Plan is the plan of a statement: *Select, *Explain, *Insert, *Update,
// *Delete, *TruncateTable, *SetAutoIncrement, *PurgeTenant, *FenceTenant, *UnfenceTenant,
// *CreateSchema, *DropSchema, *CreateTable, *AlterTable, *DropTable, *CreateStream, *AlterStream,
// *DropStream, *TruncateStream, *Emit, *Cancel, *TriggerSchedule, *Settle,
// *InsertDeadLetters, *Redrive, *DeleteDeadLetters, *SeekConsumer,
// *CreateConsumer, *AlterConsumer, *DropConsumer, *CreateSchedule,
// *AlterSchedule, *DropSchedule, or *Nothing.
type Plan interface {
	planned()
	subplans() Subplans
}

// Select is the plan of a SELECT.
type Select struct {
	Subplans
	// Columns are the columns of the result.
	Columns []bind.Column
	// Root gives the rows of the result, each with one value for each
	// column.
	Root Node
	// Page is non-nil when the SELECT is planned for pagination (page_size > 0).
	Page *PagePlan
	// Switch is the plan of ORDER BY SWITCH, or nil. A SELECT with Switch
	// has no Root and no Page: each branch of Switch has its own, and a run
	// takes the plan of one branch with Branch.
	Switch *SwitchPlan
	// ExcludingFenced is true for a CROSS TENANT EXCLUDING FENCED query.
	ExcludingFenced bool
}

// Branch returns the plan of the SELECT s with ORDER BY SWITCH that takes
// the branch i: a SELECT without Switch, with the subplans of s.
func (s *Select) Branch(i int) *Select {
	br := s.Switch.Branches[i]
	return &Select{Subplans: s.Subplans, Columns: s.Columns, Root: br.Root, Page: br.Page, ExcludingFenced: s.ExcludingFenced}
}

// Runs returns the plans that a run of the SELECT s can take: s itself, or
// the plan of each branch for a SELECT with ORDER BY SWITCH. Each has a Root,
// and a Page when the SELECT is paginated.
func (s *Select) Runs() []*Select {
	if s.Switch == nil {
		return []*Select{s}
	}
	out := make([]*Select, len(s.Switch.Branches))
	for i := range out {
		out[i] = s.Branch(i)
	}
	return out
}

// Subplans holds the plans of the subqueries of a statement, its paths, and
// the nominal types and LINKs referenced directly by the statement.
type Subplans struct {
	// Subqueries holds the node of the rows of the result of each subquery
	// of the statement, at the Index of its bind.SubqueryRef.
	Subqueries []Node
	// Paths holds the paths of the statement, at their Index. Each reads
	// the row that a LINK names by the primary key of its target.
	Paths []*bind.Path
	// Types holds nominal types referenced directly by expressions or unnest.
	Types []bind.UsedType
	// Links holds table-level LINKs traversed by expressions in the statement.
	Links []bind.UsedLink
	// optional holds, at the Index of each subquery, whether it is inside
	// an OPTIONAL item.
	optional []bool
}

// subplans returns the plans of the subqueries, and the paths.
func (s *Subplans) subplans() Subplans { return *s }

// Subqueries returns the node of the rows of the result of each subquery of
// the plan p, at the Index of its bind.SubqueryRef.
func Subqueries(p Plan) []Node {
	return p.subplans().Subqueries
}

// Paths returns the paths of the plan p, at their Index.
func Paths(p Plan) []*bind.Path {
	return p.subplans().Paths
}

// UsedTypes returns the nominal types referenced directly by expressions or
// unnest in the plan p.
func UsedTypes(p Plan) []bind.UsedType {
	return p.subplans().Types
}

// UsedLinks returns the table-level LINKs traversed by expressions in the plan p.
func UsedLinks(p Plan) []bind.UsedLink {
	return p.subplans().Links
}

// Returning is the planned RETURNING clause with precomputed local column
// slots for deferred commit-assigned event columns.
type Returning struct {
	Columns       []bind.Column
	Items         []bind.EvalExpr
	CommittedSlot []opt.Val[int]
}

// returningOf converts a bound Returning clause into a planned Returning,
// precomputing CommittedSlot for each item.
func returningOf(r bind.Returning) Returning {
	if len(r.Items) == 0 {
		return Returning{Columns: r.Columns}
	}
	items := make([]bind.EvalExpr, len(r.Items))
	slots := make([]opt.Val[int], len(r.Items))
	for i, x := range r.Items {
		items[i] = x.AsEval()
		if slot, ok := x.LocalSlot(); ok {
			slots[i] = opt.Some(slot)
		}
	}
	return Returning{Columns: r.Columns, Items: items, CommittedSlot: slots}
}

// evalMatrix converts a 2D slice of bound expressions to EvalExpr values.
func evalMatrix(rows [][]*bind.Expr) [][]bind.EvalExpr {
	if rows == nil {
		return nil
	}
	out := make([][]bind.EvalExpr, len(rows))
	for i, row := range rows {
		out[i] = bind.AsEvalSlice(row)
	}
	return out
}

// builder holds Build-local transient state that must not live on finished
// Plan structs.
type builder struct {
	rawItems map[*Project][]*bind.Expr
	subMeta  []bind.SubqueryMeta
}

func (b *builder) newProject(input Node, items []*bind.Expr) *Project {
	proj := &Project{Input: input, Items: bind.AsEvalSlice(items)}
	if b.rawItems == nil {
		b.rawItems = map[*Project][]*bind.Expr{}
	}
	b.rawItems[proj] = items
	return proj
}

// nested returns the plans of the subqueries of n, its paths, and its used
// nominal types and links.
func (b *builder) nested(n bind.Nested) Subplans {
	s := Subplans{Paths: n.Paths, Types: n.Types, Links: n.Links}
	for _, q := range n.Subqueries {
		root := b.query(q.Query)
		if q.Meta.Holds {
			if proj, ok := root.(*Project); ok {
				proj.Batch = true
			}
		}
		s.Subqueries = append(s.Subqueries, root)
		s.optional = append(s.optional, q.Meta.Optional)
		b.subMeta = append(b.subMeta, q.Meta)
	}
	return s
}

// Insert is the plan of an INSERT. It reads the key of each row that it
// writes, and the ranges of the scans of Source.
type Insert struct {
	Subplans
	Table           bind.Table
	Targets         []int
	Rows            [][]bind.EvalExpr
	Source          Node
	RowIndexed      bool
	ErrorRowIndexed bool
	OnRowErrorSkip  bool
	StreamDirect    bool
	FillsTenant     bool
	Defaults        []bind.ColumnExpr
	Generated       []bind.ColumnExpr
	AutoIncrement   []bind.AutoColumn
	OnConflict      *bind.OnConflict
	Returning
}

// Update is the plan of an UPDATE: it changes each row of the scan for
// which Where holds, and that Written takes.
type Update struct {
	Subplans
	Scan Scan
	// Where is the condition of WHERE, or None.
	Where opt.Val[bind.EvalExpr]
	Written
	// Targets holds the position of each column of SET, and Values its
	// expression.
	Targets []int
	Values  []bind.EvalExpr
	// Optional holds the 0-based OptionalID of each assignment of SET, or
	// None for an assignment without OPTIONAL.
	Optional []opt.Val[bind.OptionalID]
	// Generated holds the expression of each generated column, which reads
	// the row after SET.
	Generated []bind.ColumnExpr
	// WriteOnlyDefaults holds the DEFAULT of each StageWriteOnly column so
	// UPDATE populates only rows that omit the column from their payload.
	WriteOnlyDefaults []bind.ColumnExpr
	// AutoIncrement holds the AUTO_INCREMENT columns that SET writes.
	AutoIncrement []bind.AutoColumn
	Returning
}

// Delete is the plan of a DELETE: it removes each row of the scan for which
// Where holds, and that Written takes.
type Delete struct {
	Subplans
	Scan Scan
	// Where is the condition of WHERE, or None.
	Where opt.Val[bind.EvalExpr]
	Written
	Returning
}

// Written is how an UPDATE or a DELETE takes the rows that it writes from
// the rows of its scan for which WHERE holds, and in which order.
//
// Without Sort, the scan gives the rows in the order in which the statement
// writes them: in the order of ORDER BY, or in any order without ORDER BY.
// The statement then writes each row as the scan gives it, and stops the
// scan at the last row that LIMIT takes, so that its read ends there.
//
// With Sort, ORDER BY is in no order of the keys that the scan reads. The
// statement then reads every row for which WHERE holds, holds the first
// rows of the order of Sort that LIMIT takes, and only then evaluates SET,
// the numbers of AUTO_INCREMENT, the generated columns, and CHECK for them,
// and writes them: those of the other rows do not run, and do not fail.
type Written struct {
	// Sort holds the keys of ORDER BY, and then the columns of the primary
	// key in ascending order, which order the rows that tie. It is nil when
	// the scan gives the rows in the order of ORDER BY, or the statement
	// has no ORDER BY.
	Sort []OrderKey
	// Limit is the expression of LIMIT, or None.
	Limit opt.Val[bind.EvalExpr]
}

// written returns how the statement whose scan is s takes its rows by its
// ORDER BY and LIMIT, rows. When the keys of the scan give the order of
// ORDER BY, the scan reads in that order: in the reverse order of its key
// when ORDER BY is DESC.
func written(s *Scan, rows bind.Rows) Written {
	w := Written{Limit: rows.Limit.AsOptEval()}
	if len(rows.Order) > 0 && !inKeyOrder(rows.Order, s) {
		w.Sort = orderKeysOf(append(slices.Clip(rows.Order), primaryKeyOrder(s, rows.Order)...))
	}
	return w
}

// TruncateTable is the plan of a TRUNCATE TABLE. It reads no key and no
// range.
type TruncateTable struct{ bind.TruncateTable }

// PurgeTenant is the plan of a PURGE TENANT. It reads no key and no range.
type PurgeTenant struct{ bind.PurgeTenant }

// CreateSchema is the plan of a CREATE SCHEMA.
type CreateSchema struct{ bind.CreateSchema }

// DropSchema is the plan of a DROP SCHEMA.
type DropSchema struct{ bind.DropSchema }

// CreateType is the plan of a CREATE TYPE.
type CreateType struct{ bind.CreateType }

// DropType is the plan of a DROP TYPE.
type DropType struct{ bind.DropType }

// CreateTable is the plan of a CREATE TABLE.
type CreateTable struct{ bind.CreateTable }

// DropTable is the plan of a DROP TABLE.
type DropTable struct{ bind.DropTable }

// AlterTable is the plan of an ALTER TABLE. It reads no key and no range.
type AlterTable struct{ bind.AlterTable }

// DDLJobPlan is the plan of a bound START JOB ALTER TABLE statement.
type DDLJobPlan struct{ bind.DDLJobPlan }

// Nothing is the plan of a statement that changes nothing and returns
// nothing.
type Nothing struct{}

func (*TruncateTable) subplans() Subplans { return Subplans{} }
func (*PurgeTenant) subplans() Subplans   { return Subplans{} }
func (*CreateSchema) subplans() Subplans  { return Subplans{} }
func (*DropSchema) subplans() Subplans    { return Subplans{} }
func (*CreateType) subplans() Subplans    { return Subplans{} }
func (*DropType) subplans() Subplans      { return Subplans{} }
func (*CreateTable) subplans() Subplans   { return Subplans{} }
func (*DropTable) subplans() Subplans     { return Subplans{} }
func (*AlterTable) subplans() Subplans    { return Subplans{} }
func (*DDLJobPlan) subplans() Subplans    { return Subplans{} }
func (*Nothing) subplans() Subplans       { return Subplans{} }

func (*Select) planned()        {}
func (*Insert) planned()        {}
func (*Update) planned()        {}
func (*Delete) planned()        {}
func (*TruncateTable) planned() {}
func (*PurgeTenant) planned()   {}
func (*CreateSchema) planned()  {}
func (*DropSchema) planned()    {}
func (*CreateType) planned()    {}
func (*DropType) planned()      {}
func (*CreateTable) planned()   {}
func (*DropTable) planned()     {}
func (*AlterTable) planned()    {}
func (*DDLJobPlan) planned()    {}
func (*Nothing) planned()       {}

// Build returns the plan of the bound statement s.
func Build(s bind.Statement) Plan {
	var b builder
	p := build(s, &b)
	cover(p)
	attachCorrelated(p, &b)
	return p
}

// build returns the plan of the bound statement s, before cover.
func build(s bind.Statement, b *builder) Plan {
	return bind.MatchStatement(s, bind.StatementCases[Plan]{
		Select: func(s *bind.Select) Plan {
			if s.Switch != nil {
				return b.switchSelect(s)
			}
			out := &Select{Subplans: b.nested(s.Nested), Columns: s.Columns, ExcludingFenced: s.ExcludingFenced}
			out.Root, out.Page = b.selectRoot(&s.Query, s.Paginated)
			return out
		},
		Explain: func(s *bind.Explain) Plan { return &Explain{Of: Build(s.Statement)} },
		Insert: func(s *bind.Insert) Plan {
			p := &Insert{
				Subplans:        b.nested(s.Nested),
				Table:           s.Table,
				Targets:         s.Targets,
				Rows:            evalMatrix(s.Rows),
				RowIndexed:      s.RowIndexed,
				ErrorRowIndexed: s.ErrorRowIndexed,
				OnRowErrorSkip:  s.OnRowErrorSkip,
				StreamDirect:    s.StreamDirect,
				FillsTenant:     s.FillsTenant,
				Defaults:        s.Defaults,
				Generated:       s.Generated,
				AutoIncrement:   s.AutoIncrement,
				OnConflict:      s.OnConflict,
				Returning:       returningOf(s.Returning),
			}
			if s.Query != nil {
				p.Source = b.query(s.Query)
				if proj, ok := p.Source.(*Project); ok {
					proj.Batch = true
				}
			}
			return p
		},
		Update: func(s *bind.Update) Plan {
			u := &Update{
				Subplans:          b.nested(s.Nested),
				Scan:              buildScan(s.Table, 0, s.Where, s.Order, orderRegular, Place{}),
				Where:             s.Where.AsOptEval(),
				Targets:           s.Targets,
				Values:            bind.AsEvalSlice(s.Values),
				Optional:          s.Optional,
				Generated:         s.Generated,
				WriteOnlyDefaults: s.WriteOnlyDefaults,
				AutoIncrement:     s.AutoIncrement,
				Returning:         returningOf(s.Returning),
			}
			u.Written = written(&u.Scan, s.Rows)
			return u
		},
		Delete: func(s *bind.Delete) Plan {
			d := &Delete{
				Subplans:  b.nested(s.Nested),
				Scan:      buildScan(s.Table, 0, s.Where, s.Order, orderRegular, Place{}),
				Where:     s.Where.AsOptEval(),
				Returning: returningOf(s.Returning),
			}
			d.Written = written(&d.Scan, s.Rows)
			return d
		},
		TruncateTable: func(s *bind.TruncateTable) Plan { return &TruncateTable{*s} },
		SetAutoIncrement: func(s *bind.SetAutoIncrement) Plan {
			return &SetAutoIncrement{Subplans: b.nested(s.Nested), Table: s.Table, Pos: s.Pos, Value: s.Value.AsEval()}
		},
		PurgeTenant: func(s *bind.PurgeTenant) Plan { return &PurgeTenant{*s} },
		FenceTenant: func(s *bind.FenceTenant) Plan {
			return &FenceTenant{Subplans: b.nested(s.Nested), Replace: s.Replace.AsOptEval(), Force: s.Force}
		},
		UnfenceTenant:  func(s *bind.UnfenceTenant) Plan { return &UnfenceTenant{*s} },
		CreateSchema:   func(s *bind.CreateSchema) Plan { return &CreateSchema{*s} },
		DropSchema:     func(s *bind.DropSchema) Plan { return &DropSchema{*s} },
		CreateType:     func(s *bind.CreateType) Plan { return &CreateType{*s} },
		DropType:       func(s *bind.DropType) Plan { return &DropType{*s} },
		CreateTable:    func(s *bind.CreateTable) Plan { return &CreateTable{*s} },
		DropTable:      func(s *bind.DropTable) Plan { return &DropTable{*s} },
		AlterTable:     func(s *bind.AlterTable) Plan { return &AlterTable{*s} },
		DDLJobPlan:     func(s *bind.DDLJobPlan) Plan { return &DDLJobPlan{*s} },
		CreateStream:   func(s *bind.CreateStream) Plan { return &CreateStream{*s} },
		AlterStream:    func(s *bind.AlterStream) Plan { return &AlterStream{*s} },
		DropStream:     func(s *bind.DropStream) Plan { return &DropStream{*s} },
		TruncateStream: func(s *bind.TruncateStream) Plan { return &TruncateStream{*s} },
		CreateQueue:    func(s *bind.CreateQueue) Plan { return &CreateQueue{*s} },
		TruncateQueue:  func(s *bind.TruncateQueue) Plan { return &TruncateQueue{*s} },
		Emit: func(s *bind.Emit) Plan {
			var input EmitInput = EmitValues{Rows: evalMatrix(s.Rows)}
			if s.Query != nil {
				input = EmitQuery{Source: b.query(s.Query)}
			}
			var emitName opt.Val[EmitName]
			if s.Named {
				emitName = opt.Some(EmitName{IgnoreConflict: s.IgnoreConflict})
			}
			var vis EmitVisibility
			switch s.Visible {
			case bind.VisibleAtCommit:
				vis = EmitAtCommit{}
			case bind.VisibleAt:
				vis = EmitAt{Named: emitName}
			case bind.VisibleAfter:
				vis = EmitAfter{Named: emitName}
			}
			var mode EmitMode = EmitSync{
				FillsTenant: s.FillsTenant,
				Visibility:  vis,
			}
			if s.Async {
				mode = EmitAsync{}
			}
			return &Emit{
				Subplans:        b.nested(s.Nested),
				Stream:          s.Stream,
				Checks:          s.Checks,
				Targets:         s.Targets,
				Defaults:        s.Defaults,
				Generated:       s.Generated,
				Input:           input,
				HasOrderingKey:  s.HasOrderingKey,
				HasHeaders:      s.HasHeaders,
				Returning:       returningOf(s.Returning),
				Deferred:        s.Deferred,
				RowIndexed:      s.RowIndexed,
				ErrorRowIndexed: s.ErrorRowIndexed,
				OnRowErrorSkip:  s.OnRowErrorSkip,
				Mode:            mode,
			}
		},
		Cancel: func(s *bind.Cancel) Plan {
			return &Cancel{Subplans: b.nested(s.Nested), Target: s.Target, Receipt: s.Receipt.AsOptEval(), Name: s.Name.AsOptEval()}
		},
		TriggerSchedule: func(s *bind.TriggerSchedule) Plan {
			return &TriggerSchedule{Subplans: b.nested(s.Nested), Schedule: s.Schedule, At: s.At.AsOptEval(), Returning: returningOf(s.Returning), Deferred: s.Deferred}
		},
		Settle: func(s *bind.Settle) Plan {
			return &Settle{Subplans: b.nested(s.Nested), Action: s.Action, Target: s.Target, Receipt: s.Receipt.AsEval(), Delay: s.Delay.AsOptEval(), Reason: s.Reason.AsOptEval()}
		},
		InsertDeadLetters: func(s *bind.InsertDeadLetters) Plan {
			p := &InsertDeadLetters{
				Subplans:        b.nested(s.Nested),
				Target:          s.Target,
				Checks:          s.Checks,
				Targets:         s.Targets,
				EventTargets:    s.EventTargets,
				FillsTenant:     s.FillsTenant,
				Defaults:        s.Defaults,
				Generated:       s.Generated,
				Rows:            evalMatrix(s.Rows),
				RowIndexed:      s.RowIndexed,
				ErrorRowIndexed: s.ErrorRowIndexed,
				OnRowErrorSkip:  s.OnRowErrorSkip,
				Returning:       returningOf(s.Returning),
				Deferred:        s.Deferred,
			}
			if s.Query != nil {
				p.Source = b.query(s.Query)
			}
			return p
		},
		Redrive: func(s *bind.Redrive) Plan {
			return &Redrive{Subplans: b.nested(s.Nested), DeadLetterMatch: deadLetterMatch(s.DeadLetterMatch), Returning: returningOf(s.Returning)}
		},
		DeleteDeadLetters: func(s *bind.DeleteDeadLetters) Plan {
			return &DeleteDeadLetters{Subplans: b.nested(s.Nested), DeadLetterMatch: deadLetterMatch(s.DeadLetterMatch), Returning: returningOf(s.Returning)}
		},
		SeekConsumer: func(s *bind.SeekConsumer) Plan {
			return &SeekConsumer{Subplans: b.nested(s.Nested), Consumer: s.Consumer, Schema: s.Schema, Object: s.Object, NameIdent: s.NameIdent, To: s.To, Value: s.Value.AsOptEval()}
		},
		CreateConsumer:    func(s *bind.CreateConsumer) Plan { return &CreateConsumer{*s} },
		AlterConsumer:     func(s *bind.AlterConsumer) Plan { return &AlterConsumer{*s} },
		DropConsumer:      func(s *bind.DropConsumer) Plan { return &DropConsumer{*s} },
		CreateSchedule:    func(s *bind.CreateSchedule) Plan { return &CreateSchedule{*s} },
		AlterSchedule:     func(s *bind.AlterSchedule) Plan { return &AlterSchedule{*s} },
		DropSchedule:      func(s *bind.DropSchedule) Plan { return &DropSchedule{*s} },
		CreateRole:        func(s *bind.CreateRole) Plan { return &CreateRole{*s} },
		DropRole:          func(s *bind.DropRole) Plan { return &DropRole{*s} },
		GrantRole:         func(s *bind.GrantRole) Plan { return &GrantRole{*s} },
		RevokeRole:        func(s *bind.RevokeRole) Plan { return &RevokeRole{*s} },
		GrantPrivileges:   func(s *bind.GrantPrivileges) Plan { return &GrantPrivileges{*s} },
		RevokePrivileges:  func(s *bind.RevokePrivileges) Plan { return &RevokePrivileges{*s} },
		CreateToken:       func(s *bind.CreateToken) Plan { return &CreateToken{*s} },
		AlterToken:        func(s *bind.AlterToken) Plan { return &AlterToken{*s} },
		DropToken:         func(s *bind.DropToken) Plan { return &DropToken{*s} },
		CreateTokenIssuer: func(s *bind.CreateTokenIssuer) Plan { return &CreateTokenIssuer{*s} },
		AlterTokenIssuer:  func(s *bind.AlterTokenIssuer) Plan { return &AlterTokenIssuer{*s} },
		DropTokenIssuer:   func(s *bind.DropTokenIssuer) Plan { return &DropTokenIssuer{*s} },
		Nothing:           func(*bind.Nothing) Plan { return &Nothing{} },
	})
}

// Read is a read of a table, of a Stream, or of a Consumer by a statement,
// as EXPLAIN shows it: its name, which a conflict on the read gives too. The
// Path of a read is the name by which the statement reads the object: its
// alias, or its name, or the path of a read of a path, such as
// e.manager.manager. It is empty for the read of a check of a link.
type Read struct {
	catalog.ReadName
	// Check is true for the read of a check of a link, which reads the key
	// of the row that a link names, or the range of the rows that point to
	// a row that the statement removes.
	Check bool
	// Order tells whether the read gives the rows of a page of a paginated
	// SELECT in the order of its key.
	Order PageOrder
	// Optional is true when only OPTIONAL items of the statement use the
	// read, so a run that omits them does not read it.
	Optional bool
	// SortBranch is the label of the branch of ORDER BY SWITCH whose order
	// the read gives, and empty for every other read.
	SortBranch string
	// top is true for the top-level read of the statement: the read whose
	// order gives the rows of the base scan of its top-level query.
	top bool
	// sort is the place plus one of the read among the indexes of ORDER BY
	// of the base scan of the top-level query, by whose values the scan
	// orders its rows, or 0 for every other read. The first of them is top.
	sort int
	// base is true for a read of the base scan of the top-level query.
	base bool
	// path is true for a read of a path: a read of the rows of the target
	// of a link that a path follows.
	path bool
}

// PageOrder tells how the read of a paginated SELECT gives the rows of a
// page.
type PageOrder uint8

const (
	// NotPaged is the order of a read that gives no page: a read of a
	// statement without pagination, or a read of a path, a subquery, or a
	// check of a link.
	NotPaged PageOrder = iota
	// KeyOrderedPage is the order of a read of the order of its key, which
	// stops at the end of a page.
	KeyOrderedPage
	// HeapPage is the order of a read of every matching row, which the
	// statement sorts for each page.
	HeapPage
)

// String returns r in one line.
func (r Read) String() string {
	var b strings.Builder
	b.WriteString(r.ObjectType + " " + r.Schema + "." + r.Object + " " + r.KeyType)
	if r.KeyName != "" {
		b.WriteString(" " + r.KeyName)
	}
	b.WriteString(" (" + strings.Join(r.RangeColumns, ", ") + ")")
	return b.String()
}

// Reads returns the reads of the plan p, in the order in which the tables
// appear in the text of the statement, and then the reads of the checks of
// its links. The read of each path is right after the read where the path
// begins, and the paths of one read are in the order in which the text
// first follows them, a path before the longer paths after it. A read of
// the key of a row that a statement writes, as INSERT does, is not a read
// here: the reads of an INSERT ... SELECT are those of its query, and the
// paths that begin at the table of an INSERT, as in its RETURNING, come
// first. The read of the DLQ by a REDRIVE or a DELETE FROM dead_letters()
// comes first. The reads of the scan of a paginated SELECT have the order of
// its page. A SELECT with ORDER BY SWITCH gives the reads of its branches as
// switchReads says.
func Reads(p Plan) []Read {
	if s, ok := p.(*Select); ok && s.Switch != nil {
		return switchReads(s)
	}
	type placed struct {
		read          Read
		at, path, hop int
	}
	var all []placed
	if m := deadLetterMatchOf(p); m != nil {
		all = append(all, placed{read: Read{ReadName: m.ReadName()}, at: -1, path: -1})
	}
	page := pageOf(p)
	top := topSource(p)
	hopByPath := map[int][]Read{}
	optional := optionalScans(p)
	for _, s := range Scans(p) {
		for i, r := range s.reads() {
			if top == Node(s) {
				r.base, r.sort = true, s.sortRead(i)
				if i == s.topRead() {
					r.top = true
					if page != nil {
						r.Order = page.order()
					}
				}
			}
			r.Optional = r.Optional || optional[s]
			all = append(all, placed{read: r, at: s.At, path: -1})
		}
		if s.Bitmap != nil {
			for _, hg := range s.Bitmap.HopReads {
				if hg.Path == nil {
					continue
				}
				reads := make([]Read, len(hg.Reads))
				for i, sr := range hg.Reads {
					// The read of the key that the link of the hop names
					// reads the rows of the path, which an expression
					// outside OPTIONAL can read too.
					opt := sr.Optional && (sr.Key != hg.Path.Key || hg.Path.Optional)
					reads[i] = Read{ReadName: sr.ReadName(), Optional: opt || optional[s], path: true}
				}
				hopByPath[hg.Path.Index] = reads
			}
		}
	}
	for _, s := range StreamScans(p) {
		r := Read{ReadName: s.ReadName(), Optional: optional[s], top: top == Node(s)}
		if page != nil && page.Stream != nil && page.Stream.Scan == s {
			r.Order = page.order()
		}
		all = append(all, placed{read: r, at: s.At, path: -1})
	}
	for _, s := range DeadLetterScans(p) {
		r := Read{ReadName: s.ReadName(), Optional: optional[s], top: top == Node(s)}
		if page != nil && page.DeadLetters != nil && page.DeadLetters.Scan == s {
			r.Order = page.order()
		}
		all = append(all, placed{read: r, at: s.At, path: -1})
	}
	for _, s := range UnsettledScans(p) {
		r := Read{ReadName: s.ReadName(), Optional: optional[s], top: top == Node(s)}
		if page != nil && page.Unsettled != nil && page.Unsettled.Scan == s {
			r.Order = page.order()
		}
		all = append(all, placed{read: r, at: s.At, path: -1})
	}
	for _, s := range CompletedScans(p) {
		r := Read{ReadName: s.ReadName(), Optional: optional[s], top: top == Node(s)}
		if page != nil && page.Completed != nil && page.Completed.Scan == s {
			r.Order = page.order()
		}
		all = append(all, placed{read: r, at: s.At, path: -1})
	}
	for _, path := range Paths(p) {
		if hrs, ok := hopByPath[path.Index]; ok {
			for _, r := range hrs {
				all = append(all, placed{read: r, at: path.At, path: path.First, hop: path.Hops})
			}
			continue
		}
		r := pathRead(path)
		r.Optional, r.path = path.Optional, true
		all = append(all, placed{read: r, at: path.At, path: path.First, hop: path.Hops})
	}
	slices.SortStableFunc(all, func(a, b placed) int {
		return cmp.Or(cmp.Compare(a.at, b.at), cmp.Compare(a.path, b.path), cmp.Compare(a.hop, b.hop))
	})
	reads := make([]Read, len(all))
	for i, r := range all {
		reads[i] = r.read
	}
	return append(reads, checkReads(p)...)
}

// pathRead returns the read of the path p, as EXPLAIN shows it: a read of
// one key of the key of its target that its link names.
func pathRead(p *bind.Path) Read {
	return Read{ReadName: (*pathSource)(p).ReadName()}
}

// PathSource returns the source of the reads of the path p: the reads of the
// rows that its values name.
func PathSource(p *bind.Path) catalog.ReadSource { return (*pathSource)(p) }

// pathSource is a path, as the source of its reads.
type pathSource bind.Path

// ReadName returns the name of the read of the path, as EXPLAIN shows it.
func (p *pathSource) ReadName() catalog.ReadName {
	n := catalog.ReadName{ObjectType: catalog.ObjectTable, FullIdent: p.Target.NameIdent, Schema: p.Target.Schema, Object: p.Target.Object, Path: p.Name, PathIdent: (*bind.Path)(p).PathIdent()}
	n.KeyType, n.KeyName, n.RangeColumns = catalog.KeyName(p.Target.Def, p.Key, -1)
	n.KeyNameIdent, n.RangeColumnIdents = catalog.KeyNameIdent(p.Target.Def, p.Key, -1)
	return n
}

// Scans returns the scans of the plan p, in the order in which their tables
// appear in the text of the statement: the scans of its nodes, and of the
// nodes of its subqueries. A node that several nodes read gives its scans
// once.
func Scans(p Plan) []*Scan {
	w := walkPlan(p)
	slices.SortStableFunc(w.scans, func(a, b *Scan) int { return cmp.Compare(a.At, b.At) })
	return w.scans
}

// StreamScans returns the scans of Streams of the plan p, in the order in
// which their Streams appear in the text of the statement, as Scans does.
func StreamScans(p Plan) []*StreamScan {
	w := walkPlan(p)
	slices.SortStableFunc(w.streams, func(a, b *StreamScan) int { return cmp.Compare(a.At, b.At) })
	return w.streams
}

// DeadLetterScans returns the scans of the DLQs of the plan p,
// in the order in which they appear in the text of the statement, as Scans
// does.
func DeadLetterScans(p Plan) []*DeadLetterScan {
	w := walkPlan(p)
	slices.SortStableFunc(w.deadLetters, func(a, b *DeadLetterScan) int { return cmp.Compare(a.At, b.At) })
	return w.deadLetters
}

// UnsettledScans returns the scans of the unsettled events of the plan p, in
// the order in which they appear in the text of the statement, as Scans
// does.
func UnsettledScans(p Plan) []*UnsettledScan {
	w := walkPlan(p)
	slices.SortStableFunc(w.unsettled, func(a, b *UnsettledScan) int { return cmp.Compare(a.At, b.At) })
	return w.unsettled
}

// CompletedScans returns the scans of completed_events() of the plan p, in
// the order in which they appear in the statement text.
func CompletedScans(p Plan) []*CompletedScan {
	w := walkPlan(p)
	slices.SortStableFunc(w.completed, func(a, b *CompletedScan) int { return cmp.Compare(a.At, b.At) })
	return w.completed
}

// deadLetterMatchOf returns the read of the DLQ of the plan p of a REDRIVE or
// of a DELETE FROM dead_letters(), or nil for the plan of another statement.
// An INSERT INTO dead_letters() reads no key of the DLQ.
func deadLetterMatchOf(p Plan) *DeadLetterMatch {
	switch p := p.(type) {
	case *Redrive:
		return &p.DeadLetterMatch
	case *DeleteDeadLetters:
		return &p.DeadLetterMatch
	}
	return nil
}

// pageOf returns the page of the plan p of a paginated SELECT, or nil.
func pageOf(p Plan) *PagePlan {
	if s, ok := p.(*Select); ok {
		return s.Page
	}
	return nil
}

// walkPlan collects the scans of the nodes of the plan p, and of the nodes
// of its subqueries.
func walkPlan(p Plan) *walk {
	var w walk
	var roots []Node
	switch p := p.(type) {
	case *Select:
		for _, r := range p.Runs() {
			roots = append(roots, r.Root)
		}
	case *Insert:
		roots = append(roots, p.Source)
	case *Emit:
		roots = MatchEmitInput(p.Input, EmitInputCases[[]Node]{
			Values: func(EmitValues) []Node { return roots },
			Query:  func(q EmitQuery) []Node { return append(roots, q.Source) },
		})
	case *InsertDeadLetters:
		roots = append(roots, p.Source)
	case *Update:
		w.scans = append(w.scans, &p.Scan)
	case *Delete:
		w.scans = append(w.scans, &p.Scan)
	}
	roots = append(roots, Subqueries(p)...)
	Walk(w.visit, roots...)
	return &w
}

// optionalScans returns the nodes of the subqueries of the plan p that are
// inside OPTIONAL items: their scans, scans of Streams, and scans of DLQs.
func optionalScans(p Plan) map[Node]bool {
	sub := p.subplans()
	var roots []Node
	for i, n := range sub.Subqueries {
		if sub.optional[i] {
			roots = append(roots, n)
		}
	}
	return Reachable(roots...)
}

// walk collects the scans of the nodes of a plan.
type walk struct {
	scans       []*Scan
	streams     []*StreamScan
	deadLetters []*DeadLetterScan
	unsettled   []*UnsettledScan
	completed   []*CompletedScan
}

// visit records n if it is a scan node.
func (w *walk) visit(n Node) {
	switch n := n.(type) {
	case *Scan:
		w.scans = append(w.scans, n)
	case *StreamScan:
		w.streams = append(w.streams, n)
	case *DeadLetterScan:
		w.deadLetters = append(w.deadLetters, n)
	case *UnsettledScan:
		w.unsettled = append(w.unsettled, n)
	case *CompletedScan:
		w.completed = append(w.completed, n)
	}
}
