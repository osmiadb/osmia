package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Unnest is the source of the item unnest(arr) of FROM: one row for each
// element of the Array, in the order of the elements. When Unpack is false,
// each row has one column (the element itself). When Unpack is true, each
// element is a Struct whose fields become the Cols columns of the row.
type Unnest struct {
	// Array is the argument. It can read the columns of the items of FROM
	// before the item, and of the levels that enclose the query.
	Array *Expr
	// Unpack is true when each element of Array is a Struct unpacked into
	// Cols row columns.
	Unpack bool
	// Cols is the number of columns produced per element (at least 1).
	Cols int
}

func (*Unnest) source() {}

// ScheduledEvents is the source of the item scheduled_events(<stream|queue>)
// of FROM: the scheduled events of the Stream or the Queue, which are
// committed and not visible yet. The row of an event has the columns of
// catalog.ScheduledSystemColumns, and then the columns of the events.
type ScheduledEvents struct {
	Stream Stream
	// As is the name of the item: the name that AS gives, or else the name
	// of the Stream or the Queue. AsIdent carries its validated identifier
	// for errors and logs.
	As      string
	AsIdent dberr.Ident
}

func (*ScheduledEvents) source() {}

// EventOwner is a Consumer or a Queue whose state a statement reads: its
// DLQ, or its unsettled events. The row of an event has system columns of
// the read, and then the columns of the events.
type EventOwner struct {
	catalog.DeadLetters
	// Schema is the name of the namespace of the Consumer or the Queue, and
	// Object its name. Name is the two joined by a dot. NameIdent carries
	// the validated qualified name for errors and logs.
	Schema, Object, Name string
	NameIdent            dberr.Ident
	// Every is true when the statement reads the events of every tenant: a
	// CROSS TENANT query. Otherwise the statement reads the events of the
	// tenant of its transaction, which its run gives, or the events with no
	// tenant for a transaction without one.
	Every bool
	// As is the name of the item of FROM: the name that AS gives, or else
	// the name of the Consumer or the Queue. It is empty for the DLQ that a
	// REDRIVE or a DELETE FROM dead_letters() takes from. AsIdent carries
	// the same name as a validated dberr.Ident.
	As      string
	AsIdent dberr.Ident
	// EventsSchema and EventsObject are the name of the object of the
	// events, the Stream of the Consumer or the Queue, with its namespace
	// and in it. Reads holds the columns of the events that the statement
	// reads, by their positions in Events.Columns.
	EventsSchema, EventsObject string
	EventsIdent                dberr.Ident
	Reads                      *ColumnSet
}

// DeadLetters is the source of the item dead_letters(<consumer|queue>) of
// FROM: the events in the DLQ of the Consumer or the Queue. The row of an
// event has the columns of catalog.DeadLetterSystemColumns, and then the
// columns of the events.
type DeadLetters struct {
	EventOwner
}

func (*DeadLetters) source() {}

// UnsettledEvents is the source of the item unsettled_events(<consumer|queue>)
// of FROM: the visible events of the Consumer or the Queue that are not
// settled, with the state of their delivery. The row of an event has the
// columns of catalog.UnsettledSystemColumns, and then the columns of the
// events.
type UnsettledEvents struct {
	EventOwner
}

func (*UnsettledEvents) source() {}

// CompletedEvents is the source of the item
// completed_events(<consumer|queue|schedule>) of FROM: the bounded terminal
// records for the Consumer, Queue, or Schedule. Each row carries the eight
// fixed columns of catalog.CompletedSystemColumns followed by the target's
// TENANT KEY column when the target declares TENANT KEY.
type CompletedEvents struct {
	EventOwner
}

func (*CompletedEvents) source() {}

// tableKernel is the kernel of a signature of a table function: it adds the
// relation of the rows of the call c, the item f of FROM, to the scope sc of
// the binder b, and returns the source of the rows.
type tableKernel func(b queryBinder, c *call, f *syntax.TableFunc, sc *scope) (Source, error)

// tableFunctions holds the kernels of the signatures of the table
// functions.
type tableFunctions struct{}

// tableKernels holds the kernel of each signature of the table functions.
var tableKernels = functions.TableKernels[tableKernel](tableFunctions{})

// tableFunction binds the item f of FROM, a call of a function that returns
// rows. It checks the call as compileCall checks a call in an expression,
// and the kernel of its signature adds the relation of the rows to the scope
// sc. A name that no table function has fails with SQL_SYNTAX, as for a
// function in an expression.
func (b queryBinder) tableFunction(f *syntax.TableFunc, sc *scope) (Source, error) {
	name := typerule.LowerASCII(f.Name.Name)
	fn, ok := functions.Lookup(name)
	if ok && fn.Kind() == functions.KindTable {
		b.s.out.checkWatchFunction(fn, f.Pos())
	}
	if name == "unsettled_events" && !b.s.cfg.readOnly {
		return nil, typerule.At(dberr.New(reasons.InvalidRequest, "a statement of a transaction that writes cannot read unsettled_events(), whose rows change with each delivery; read them with Query, or in a read-only transaction"), f.Pos())
	}
	if name == "completed_events" && !b.s.cfg.readOnly {
		return nil, typerule.At(dberr.New(reasons.InvalidRequest, "a statement of a transaction that writes cannot read completed_events(), whose records do not participate in OCC conflict tracking; read them with Query, or in a read-only transaction"), f.Pos())
	}
	if !ok || fn.Kind() != functions.KindTable {
		return nil, typerule.At(dberr.NewMsg(reasons.SqlSyntax, dberr.Sprintf("the DB has no function %s in FROM", dberr.IdentOf(f.Name))), f.Pos())
	}
	e := &syntax.Call{Name: f.Name, Args: f.Args}
	form, err := callForm(fn, e)
	if err != nil {
		return nil, err
	}
	if name == "unnest" {
		// Unnest compiles its argument with expected array types from any
		// column list or top-level INSERT ... SELECT targets.
		c := &call{name: name, at: f.Pos(), sig: form.Signatures()[0], written: f.Args}
		return tableKernels.Of(c.sig)(b, c, f, sc)
	}
	c, err := callBinder(b).bindCall(form, e, sc)
	if err != nil {
		return nil, err
	}
	return tableKernels.Of(c.sig)(b, c, f, sc)
}

// Unnest is the kernel of unnest(arr) in FROM, both standalone 1-item
// FROM unnest(<expr>) [AS <alias>[(<col1> [<T1>], ...)]] and 2-item
// FROM <item>, unnest(<expr>) [AS <name>].
func (tableFunctions) Unnest(functions.Signature) tableKernel {
	return func(b queryBinder, c *call, f *syntax.TableFunc, sc *scope) (Source, error) {
		return b.bindUnnest(c.name, f, sc)
	}
}

func (b queryBinder) bindUnnest(fnName string, f *syntax.TableFunc, sc *scope) (Source, error) {
	arg := f.Args[0]
	if len(f.Columns) == 0 {
		return b.bindUnnestNoCols(fnName, f, arg, sc)
	}
	return b.bindUnnestWithCols(f, arg, sc)
}

// bindUnnestNoCols handles FROM unnest(<expr>) [AS <name>] and
// FROM <item>, unnest(<expr>) [AS <name>].
func (b queryBinder) bindUnnestNoCols(fnName string, f *syntax.TableFunc, arg syntax.Expr, sc *scope) (Source, error) {
	colName := fnName
	colID := dberr.IdentOf(functions.Unnest)
	if f.Alias != nil {
		colName = f.Alias.Name
		colID = dberr.IdentOf(f.Alias)
	}
	var x *Expr
	var err error
	unpack := false
	var colType types.Type
	if len(sc.relations) == 0 {
		colTypes, inferred, ierr := b.inferUnnestInsertTypes(f, sc, colName, []string{colName}, []dberr.Ident{colID})
		if ierr != nil {
			return nil, ierr
		}
		if inferred && typerule.RankOf(arg) >= typerule.TakesAll {
			t0 := colTypes[0]
			if types.CheckElement(t0) != nil {
				if typerule.RankOf(arg) == typerule.ParamOnly {
					fieldName := colName
					if _, perr := types.ParseName("field", fieldName); perr != nil {
						fieldName = "_col0"
					}
					x, err = b.compileUnnestWrappedSingle(arg, sc, fieldName, t0)
					if err != nil {
						return nil, err
					}
					unpack = true
					colType = t0
				}
			} else {
				arrType, aerr := types.ArrayOf(t0)
				if aerr != nil {
					return nil, aerr
				}
				x, err = b.compileUnnestArray(arg, sc, arrType)
				if err != nil {
					return nil, err
				}
			}
		}
	}
	if x == nil {
		x, err = exprBinder(b).compile(arg, sc)
		if err != nil {
			return nil, err
		}
	}
	if err := checkUnnestArray(arg, x.typ); err != nil {
		return nil, err
	}
	if !unpack {
		colType = x.typ.Elem()
	}
	r := &relation{
		name:       opt.Some(colID),
		columns:    []Column{{Name: colName, Type: colType}},
		colIDs:     []dberr.Ident{colID},
		qualifiers: []qualifier{{name: colName}},
	}
	if err := sc.add(r, f.Pos()); err != nil {
		return nil, err
	}
	return &Unnest{Array: x, Unpack: unpack, Cols: 1}, nil
}

// bindUnnestWithCols handles standalone FROM unnest(<expr>) AS <alias>(<col1> [<T1>], ...).
func (b queryBinder) bindUnnestWithCols(f *syntax.TableFunc, arg syntax.Expr, sc *scope) (Source, error) {
	if len(f.Columns) > types.MaxFields {
		return nil, dberr.New(reasons.InvalidValue, fmt.Sprintf("unnest has %d columns, more than the limit of %d fields", len(f.Columns), types.MaxFields))
	}
	colNames := make([]string, len(f.Columns))
	colIDs := make([]dberr.Ident, len(f.Columns))
	seen := make(map[string]bool, len(f.Columns))
	for i, c := range f.Columns {
		if err := types.CheckName("field", c.Name.Name); err != nil {
			return nil, err
		}
		if seen[c.Name.Name] {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("unnest has two columns with the name %s", dberr.IdentOf(c.Name)))
		}
		seen[c.Name.Name] = true
		colNames[i] = c.Name.Name
		colIDs[i] = dberr.IdentOf(c.Name)
	}

	var colTypes []types.Type
	hasTypes := false
	if f.Columns[0].Type != nil {
		colTypes = make([]types.Type, len(f.Columns))
		for i, c := range f.Columns {
			t, err := typerule.BindType(c.Type, b.s.out.nominalType(b.s.cfg.catalog.Uses))
			if err != nil {
				return nil, err
			}
			colTypes[i] = t
		}
		hasTypes = true
	} else {
		inferred, ok, err := b.inferUnnestInsertTypes(f, sc, f.Alias.Name, colNames, colIDs)
		if err != nil {
			return nil, err
		}
		if ok {
			colTypes = inferred
			hasTypes = true
		}
	}

	var x *Expr
	var unpack bool
	var err error
	if hasTypes {
		x, unpack, err = b.compileUnnestTyped(f, arg, sc, colNames, colIDs, colTypes)
	} else {
		x, colTypes, unpack, err = b.compileUnnestUntyped(f, arg, sc, colNames, colIDs)
	}
	if err != nil {
		return nil, err
	}

	cols := make([]Column, len(colNames))
	for i, name := range colNames {
		cols[i] = Column{Name: name, Type: colTypes[i]}
	}
	r := &relation{
		name:       opt.Some(dberr.IdentOf(f.Alias)),
		columns:    cols,
		colIDs:     colIDs,
		qualifiers: []qualifier{{name: f.Alias.Name}},
	}
	if err := sc.add(r, f.Pos()); err != nil {
		return nil, err
	}
	return &Unnest{Array: x, Unpack: unpack, Cols: len(cols)}, nil
}

// compileUnnestTyped compiles arg when column types colTypes are known (either
// written explicitly or reverse-inferred from top-level INSERT ... SELECT).
func (b queryBinder) compileUnnestTyped(f *syntax.TableFunc, arg syntax.Expr, sc *scope, colNames []string, colIDs []dberr.Ident, colTypes []types.Type) (*Expr, bool, error) {
	if len(colNames) >= 2 {
		fields := make([]types.Field, len(colNames))
		for i, name := range colNames {
			fields[i] = types.Field{Name: name, Type: colTypes[i]}
		}
		structType, err := types.StructOf(fields)
		if err != nil {
			return nil, false, err
		}
		arrType, err := types.ArrayOf(structType)
		if err != nil {
			return nil, false, err
		}
		x, err := b.compileUnnestArrayType(arg, sc, arrType)
		if err != nil {
			return nil, false, err
		}
		return x, true, nil
	}

	// Single declared column: flat Array(T1), unless <expr> is already a
	// 1-field Array(Struct(<col1> <T1>)), or <expr> is a parameter and T1
	// cannot be an Array element (Nullable, Array, or JSON), in which case
	// the parameter is inferred as 1-field Array(Struct(<col1> <T1>)).
	c0, t0 := colNames[0], colTypes[0]
	if typerule.RankOf(arg) < typerule.TakesAll {
		x, err := exprBinder(b).compile(arg, sc)
		if err != nil {
			return nil, false, err
		}
		if err := checkUnnestArray(arg, x.typ); err != nil {
			return nil, false, err
		}
		elem := x.typ.Elem()
		if t0.Accepts(elem) && elem.NonNull().Equal(t0.NonNull()) {
			return x, false, nil
		}
		if elem.Kind() == types.Struct && len(elem.Fields()) == 1 && elem.Fields()[0].Name == c0 && elem.Fields()[0].Type.Equal(t0) {
			return x, true, nil
		}
		return nil, false, typerule.Mismatch(arg.Pos(), dberr.Sprintf("unnest expects Array(%s) or Array(Struct(%s %s)), and the argument has the type %s", dberr.IdentOf(t0), colIDs[0], dberr.IdentOf(t0), dberr.IdentOf(x.typ)))
	}

	if arrLit, ok := arg.(*syntax.ArrayLit); ok && len(arrLit.Elems) > 0 && isNamedSingleStructLit(arrLit, c0) {
		x, err := b.compileUnnestWrappedSingle(arg, sc, c0, t0)
		if err != nil {
			return nil, false, err
		}
		return x, true, nil
	}

	if types.CheckElement(t0) != nil {
		if typerule.RankOf(arg) == typerule.ParamOnly {
			x, err := b.compileUnnestWrappedSingle(arg, sc, c0, t0)
			if err != nil {
				return nil, false, err
			}
			return x, true, nil
		}
		pos := arg.Pos()
		if f.Columns[0].Type != nil {
			pos = f.Columns[0].Type.Pos()
		}
		return nil, false, typerule.Mismatch(pos, dberr.Sprintf("unnest of one column expands a flat Array(%s), and an Array does not hold Nullable, Array, or JSON elements", dberr.IdentOf(t0)))
	}
	arrType, err := types.ArrayOf(t0)
	if err != nil {
		return nil, false, err
	}
	x, err := b.compileUnnestArrayType(arg, sc, arrType)
	if err != nil {
		return nil, false, err
	}
	return x, false, nil
}

// compileUnnestWrappedSingle compiles arg as Array(Struct(<fieldName> <t0>)),
// enforcing types.MaxDepth via StructOf and ArrayOf.
func (b queryBinder) compileUnnestWrappedSingle(arg syntax.Expr, sc *scope, fieldName string, t0 types.Type) (*Expr, error) {
	structType, err := types.StructOf([]types.Field{{Name: fieldName, Type: t0}})
	if err != nil {
		return nil, err
	}
	arrType, err := types.ArrayOf(structType)
	if err != nil {
		return nil, err
	}
	return b.compileUnnestArrayType(arg, sc, arrType)
}

// compileUnnestArrayType compiles arg against arrType and checks that the
// resulting type is a complete non-Nullable Array accepted by arrType.
func (b queryBinder) compileUnnestArrayType(arg syntax.Expr, sc *scope, arrType types.Type) (*Expr, error) {
	x, err := b.compileUnnestArray(arg, sc, arrType)
	if err != nil {
		return nil, err
	}
	if err := checkUnnestArray(arg, x.typ); err != nil {
		return nil, err
	}
	if !arrType.Accepts(x.typ) {
		return nil, typerule.Mismatch(arg.Pos(), dberr.Sprintf("unnest expects %s, and the argument has the type %s", dberr.IdentOf(arrType), dberr.IdentOf(x.typ)))
	}
	return x, nil
}

// compileUnnestUntyped compiles arg when column types were omitted and not
// reverse-inferred from a top-level INSERT ... SELECT. The argument itself
// must have a fixed complete static Array type.
func (b queryBinder) compileUnnestUntyped(f *syntax.TableFunc, arg syntax.Expr, sc *scope, colNames []string, colIDs []dberr.Ident) (*Expr, []types.Type, bool, error) {
	x, err := exprBinder(b).compile(arg, sc)
	if err != nil {
		return nil, nil, false, err
	}
	if err := checkUnnestArray(arg, x.typ); err != nil {
		return nil, nil, false, err
	}
	elem := x.typ.Elem()
	if len(colNames) >= 2 {
		if elem.Kind() != types.Struct || len(elem.Fields()) != len(colNames) {
			return nil, nil, false, typerule.Mismatch(arg.Pos(), dberr.Sprintf("unnest declares %d columns, and the argument has elements of the type %s; provide Array(Struct(...)) with matching fields", len(colNames), dberr.IdentOf(elem)))
		}
		colTypes := make([]types.Type, len(colNames))
		for i, field := range elem.Fields() {
			if field.Name != colNames[i] {
				return nil, nil, false, typerule.Mismatch(f.Columns[i].Name.Pos(), dberr.Sprintf("unnest column %d is named %s, and field %d of %s is named %s", i+1, colIDs[i], i+1, dberr.IdentOf(elem), nameIdent("field", field.Name)))
			}
			colTypes[i] = field.Type
		}
		return x, colTypes, true, nil
	}
	if elem.Kind() == types.Struct && len(elem.Fields()) == 1 && elem.Fields()[0].Name == colNames[0] {
		return x, []types.Type{elem.Fields()[0].Type}, true, nil
	}
	return x, []types.Type{elem}, false, nil
}

// isNamedSingleStructLit reports whether every element of arrLit is a named
// 1-field STRUCT(<expr> AS <colName>).
func isNamedSingleStructLit(arrLit *syntax.ArrayLit, colName string) bool {
	for _, el := range arrLit.Elems {
		sl, ok := el.(*syntax.StructLit)
		if !ok || len(sl.Fields) != 1 || sl.Fields[0].Name == nil || sl.Fields[0].Name.Name != colName {
			return false
		}
	}
	return true
}

// inferUnnestInsertTypes reverse-infers the column types for a standalone
// FROM unnest(...) AS <alias>(<colNames...>) when it is the FROM item of a
// top-level INSERT INTO <table> (<targets...>) SELECT ... and every column in
// colNames is wired directly into a target column.
func (b queryBinder) inferUnnestInsertTypes(f *syntax.TableFunc, sc *scope, alias string, colNames []string, colIDs []dberr.Ident) ([]types.Type, bool, error) {
	if sc.level == nil || sc.level != b.s.ec.insertLevel || len(sc.level.targets) == 0 {
		return nil, false, nil
	}
	var sel *syntax.Select
	for _, s := range b.s.ec.insertSelects {
		if s.From != nil && s.From.First == f && s.From.Unnest == nil {
			sel = s
			break
		}
	}
	if sel == nil {
		return nil, false, nil
	}
	targets := sc.level.targets
	colIndex := make(map[string]int, len(colNames))
	for i, name := range colNames {
		colIndex[name] = i
	}
	inferred := make([]types.Type, len(colNames))
	has := make([]bool, len(colNames))
	record := func(ci int, t types.Type, pos int) error {
		if has[ci] {
			if !inferred[ci].Equal(t) {
				return typerule.Mismatch(pos, dberr.Sprintf("unnest column %s is wired to INSERT target columns of conflicting types %s and %s", colIDs[ci], dberr.IdentOf(inferred[ci]), dberr.IdentOf(t)))
			}
			return nil
		}
		inferred[ci] = t
		has[ci] = true
		return nil
	}

	tIdx := 0
	for _, item := range sel.Items {
		if item.Star {
			if item.Table != nil && (item.Table.Schema != nil || item.Table.Name.Name != alias) {
				return nil, false, nil
			}
			if tIdx+len(colNames) > len(targets) {
				return nil, false, nil
			}
			for ci := range colNames {
				if err := record(ci, targets[tIdx+ci], item.At); err != nil {
					return nil, false, err
				}
			}
			tIdx += len(colNames)
			continue
		}
		if tIdx >= len(targets) {
			tIdx++
			continue
		}
		if ref, ok := item.Expr.(*syntax.ColumnRef); ok {
			var name string
			switch len(ref.Parts) {
			case 1:
				name = ref.Parts[0].Name
			case 2:
				if ref.Parts[0].Name == alias {
					name = ref.Parts[1].Name
				}
			}
			if ci, ok := colIndex[name]; ok {
				if err := record(ci, targets[tIdx], item.Expr.Pos()); err != nil {
					return nil, false, err
				}
			}
		}
		tIdx++
	}
	for _, ok := range has {
		if !ok {
			return nil, false, nil
		}
	}
	return inferred, true, nil
}

// compileUnnestArray checks the argument arg of unnest where it expects
// arrType, an Array that is not Nullable. A parameter takes arrType as its
// type, without Nullable, so that its NULL fails with TYPE_MISMATCH and is
// not expanded to no rows.
func (b queryBinder) compileUnnestArray(arg syntax.Expr, sc *scope, arrType types.Type) (*Expr, error) {
	if p, ok := arg.(*syntax.Param); ok {
		return exprBinder(b).compileExactParam(p, arrType)
	}
	return exprBinder(b).compileAs(arg, sc, typerule.Expect{T: arrType})
}

// checkUnnestArray verifies that typ is a complete Array type that is not
// Nullable: unnest does not expand a missing Array to no rows.
func checkUnnestArray(arg syntax.Expr, typ types.Type) error {
	switch {
	case typerule.IsNull(typ):
		return typerule.Mismatch(arg.Pos(), dberr.Sprintf("unnest takes an Array, and the argument has the type NULL"))
	case typ.Nullable() && typ.Kind() == types.Array:
		return typerule.Mismatch(arg.Pos(), dberr.Sprintf("the function unnest takes an Array that is not Nullable, and the argument has the type %s; write COALESCE(<array>, ARRAY[]) to expand NULL to no rows", dberr.IdentOf(typ)))
	case typ.Kind() != types.Array:
		return typerule.Mismatch(arg.Pos(), dberr.Sprintf("the function unnest takes Array as its argument 1, and the argument has the type %s", dberr.IdentOf(typ)))
	case !typ.Complete():
		return typerule.Mismatch(arg.Pos(), dberr.Sprintf("the Array of unnest does not give the type of its elements; write CAST(<array> AS Array(<type>))"))
	}
	return nil
}

// ScheduledEvents is the kernel of scheduled_events(<stream|queue>). The
// argument is the name of a Stream or a Queue, with or without its
// namespace, and not an expression: another argument fails with
// TYPE_MISMATCH. The statement uses the object as FROM <stream> does, and
// reads the scheduled events of the same tenants. The item has the name
// that AS gives, or else the name of the Stream or the Queue. _receipt is not
// Nullable: each scheduled event has one.
func (tableFunctions) ScheduledEvents(functions.Signature) tableKernel {
	return func(b queryBinder, c *call, f *syntax.TableFunc, sc *scope) (Source, error) {
		name, err := objectArg(c, "a stream or a queue")
		if err != nil {
			return nil, err
		}
		s, err := eventBinder(b).useEvents(name, catalog.ObjectStream, catalog.KindStream, catalog.KindQueue)
		if err != nil {
			return nil, typerule.At(err, c.written[0].Pos())
		}
		if err := b.s.out.recordEventRead(s.Kind, s.Schema, s.Object, s.Events, s.Every, b.s.ec.crossPriv()); err != nil {
			return nil, err
		}
		r := eventRelation(s, catalog.ScheduledSystemColumns(), false, f.Alias)
		r.at = f.Pos()
		if err := sc.add(r, f.Pos()); err != nil {
			return nil, err
		}
		return &ScheduledEvents{Stream: s, As: r.nameText(), AsIdent: r.nameIdent()}, nil
	}
}

// objectArg returns the argument of the call c of a table function, the
// name of an object, with or without its namespace. what names the kinds of
// the object in an error. An expression fails with TYPE_MISMATCH.
func objectArg(c *call, what dberr.ConstMsg) (*syntax.ObjectName, error) {
	arg := c.written[0]
	ref, ok := arg.(*syntax.ColumnRef)
	if !ok || len(ref.Parts) > 2 {
		return nil, typerule.Mismatch(arg.Pos(), dberr.Sprintf("the function %s takes the name of %s as its argument 1, not an expression", dberr.IdentOf(c.fn), dberr.Const(what)))
	}
	if len(ref.Parts) == 2 {
		return syntax.QualifiedObjectName(ref.Parts[0], ref.Parts[1]), nil
	}
	return syntax.UnqualifiedObjectName(ref.Parts[len(ref.Parts)-1]), nil
}

// DeadLetters is the kernel of dead_letters(<consumer|queue>). The argument
// is the name of a Consumer or a Queue, with or without its namespace, and
// not an expression: another argument fails with TYPE_MISMATCH. The
// statement reads the DLQ of the tenants that a read of the events of the
// Consumer or the Queue reads. The item has the name that AS gives, or else
// the name of the Consumer or the Queue.
func (tableFunctions) DeadLetters(functions.Signature) tableKernel {
	return func(b queryBinder, c *call, f *syntax.TableFunc, sc *scope) (Source, error) {
		name, err := objectArg(c, "a consumer or a queue")
		if err != nil {
			return nil, err
		}
		src, err := eventBinder(b).deadLetters(name, c.written[0].Pos())
		if err != nil {
			return nil, err
		}
		if err := b.s.out.recordEventRead(src.Kind, src.Schema, src.Object, src.Events, src.Every, b.s.ec.crossPriv()); err != nil {
			return nil, err
		}
		r := deadLetterRelation(src, f.Pos(), f.Alias)
		if err := sc.add(r, f.Pos()); err != nil {
			return nil, err
		}
		src.As = r.nameText()
		src.AsIdent = r.nameIdent()
		return src, nil
	}
}

// deadLetters returns the DLQ of the Consumer or the Queue name, written at
// the offset pos, as eventOwner returns the object.
func (b eventBinder) deadLetters(name *syntax.ObjectName, pos int) (*DeadLetters, error) {
	owner, err := b.eventOwner(name, pos)
	if err != nil {
		return nil, err
	}
	return &DeadLetters{EventOwner: *owner}, nil
}

// eventOwner returns the Consumer, the Queue, or the Schedule name, written
// at the offset pos, as the statement reads its DLQ or its unsettled
// events: of the tenant of the transaction, of the events with no tenant
// for a request without a tenant, or of every tenant for a CROSS TENANT
// query, whose target the object is. The statement uses the definition of
// the object. A request out of the partition of the events fails with
// INVALID_REQUEST: a Schedule takes no tenant and no CROSS TENANT.
func (b eventBinder) eventOwner(name *syntax.ObjectName, pos int) (*EventOwner, error) {
	target, nsName, found, err := lookupObject(name, b.s.cfg.catalog.Uses)
	if err != nil {
		return nil, typerule.At(err, pos)
	}
	full := nsName + "." + name.Name.Name
	if !found || (target.Kind != catalog.KindConsumer && target.Kind != catalog.KindQueue && target.Kind != catalog.KindSchedule) {
		return nil, typerule.At(catalog.NotFound(catalog.ObjectConsumer, dberr.Qualified(nameIdent("schema", nsName), dberr.IdentOf(name.Name))), pos)
	}
	d, found, err := b.s.cfg.catalog.Uses.Descriptor(target.ID)
	if err != nil {
		return nil, err
	}
	dl := catalog.DeadLetters{Kind: target.Kind, ID: target.ID, EventsObjectID: target.ID}
	var events *catalog.EventSchema
	eventsSchema, eventsObject := nsName, name.Name.Name
	switch d := d.(type) {
	case *catalog.Consumer:
		st, ok, err := b.s.cfg.catalog.Uses.Descriptor(d.Stream)
		if err != nil {
			return nil, err
		}
		if s, isStream := st.(*catalog.Stream); ok && isStream {
			dl.EventsObjectID, events = d.Stream, &s.Schema
			eventsSchema, eventsObject = d.StreamSchema, d.StreamName
		}
	case *catalog.Queue:
		events = &d.Schema
	case *catalog.Schedule:
		events = d.Events()
	}
	if !found || events == nil {
		return nil, fmt.Errorf("the name of the object %d names no definition of a consumer, a queue, or a schedule with events", target.ID)
	}
	dl.Events = events
	kind := catalog.KindStream
	if target.Kind == catalog.KindQueue || target.Kind == catalog.KindSchedule {
		kind = target.Kind
	}
	across, err := b.checkEventsAccess(catalog.StreamRef{Kind: kind, ID: dl.EventsObjectID, Events: events, Name: full, NameIdent: qualifiedIdent(full)})
	if err != nil {
		return nil, typerule.At(err, pos)
	}
	b.s.out.readsAcross(across)
	var eventsIdent dberr.Ident
	if eventsSchema != "" && eventsObject != "" {
		eventsIdent = dberr.Qualified(nameIdent("schema", eventsSchema), nameIdent("object", eventsObject))
	}
	return &EventOwner{
		DeadLetters:  dl,
		Schema:       nsName,
		Object:       name.Name.Name,
		Name:         full,
		NameIdent:    qualifiedIdent(full),
		Every:        b.s.ec.cross,
		EventsSchema: eventsSchema,
		EventsObject: eventsObject,
		EventsIdent:  eventsIdent,
		Reads:        newColumnSet(len(events.Columns)),
	}, nil
}

// deadLetterRelation returns the relation of the events of the DLQ d, with
// the columns of catalog.DeadLetterSystemColumns and then the columns of
// the events, at the offset at. alias is the name that AS gives, or nil:
// then the name of the Consumer or the Queue names the relation.
func deadLetterRelation(d *DeadLetters, at int, alias *syntax.Ident) *relation {
	return ownerRelation(&d.EventOwner, d.DeadLetterColumns(), at, alias)
}

// ownerRelation returns the relation of the events of the Consumer or the
// Queue o, with the system columns system and then the columns of the
// events, at the offset at, as deadLetterRelation says.
func ownerRelation(o *EventOwner, system []catalog.StreamColumn, at int, alias *syntax.Ident) *relation {
	s := Stream{StreamRef: catalog.StreamRef{Events: o.Events, Every: o.Every}, Schema: o.Schema, Object: o.Object, Reads: o.Reads}
	r := eventRelation(s, system, false, alias)
	r.at = at
	r.eventsID, r.eventsName = o.EventsObjectID, o.EventsSchema+"."+o.EventsObject
	return r
}

// UnsettledEvents is the kernel of unsettled_events(<consumer|queue>). The
// argument is the name of a Consumer or a Queue, as for dead_letters(). The
// statement reads the unsettled events of the tenants that a read of the
// events of the Consumer or the Queue reads. The item has the name that AS
// gives, or else the name of the Consumer or the Queue.
func (tableFunctions) UnsettledEvents(functions.Signature) tableKernel {
	return func(b queryBinder, c *call, f *syntax.TableFunc, sc *scope) (Source, error) {
		name, err := objectArg(c, "a consumer or a queue")
		if err != nil {
			return nil, err
		}
		owner, err := eventBinder(b).eventOwner(name, c.written[0].Pos())
		if err != nil {
			return nil, err
		}
		if err := b.s.out.recordEventRead(owner.Kind, owner.Schema, owner.Object, owner.Events, owner.Every, b.s.ec.crossPriv()); err != nil {
			return nil, err
		}
		src := &UnsettledEvents{EventOwner: *owner}
		r := ownerRelation(&src.EventOwner, src.UnsettledColumns(), f.Pos(), f.Alias)
		if err := sc.add(r, f.Pos()); err != nil {
			return nil, err
		}
		src.As = r.nameText()
		src.AsIdent = r.nameIdent()
		return src, nil
	}
}

// CompletedEvents is the kernel of completed_events(<consumer|queue|schedule>).
// It accepts CONSUMER, QUEUE, or SCHEDULE targets (rejecting TABLE and STREAM
// with INVALID_REQUEST and missing names with OBJECT_NOT_FOUND), authorizes
// SELECT on the target (plus CROSS TENANT SELECT on the tenant type for CROSS
// TENANT queries), and exposes the 8 fixed system columns plus the trailing
// TENANT KEY column on TENANT KEY targets.
func (tableFunctions) CompletedEvents(functions.Signature) tableKernel {
	return func(b queryBinder, c *call, f *syntax.TableFunc, sc *scope) (Source, error) {
		name, err := objectArg(c, "a consumer, a queue, or a schedule")
		if err != nil {
			return nil, err
		}
		pos := c.written[0].Pos()
		if target, nsName, found, err := lookupObject(name, b.s.cfg.catalog.Uses); err != nil {
			return nil, typerule.At(err, pos)
		} else if found && (target.Kind == catalog.KindTable || target.Kind == catalog.KindStream) {
			full := nsName + "." + name.Name.Name
			return nil, typerule.At(dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("completed_events() takes a consumer, a queue, or a schedule, not the %s %s", objectKindWord(target.Kind), qualifiedIdent(full))), pos)
		}
		owner, err := eventBinder(b).eventOwner(name, pos)
		if err != nil {
			return nil, err
		}
		if err := b.s.out.recordEventRead(owner.Kind, owner.Schema, owner.Object, owner.Events, owner.Every, b.s.ec.crossPriv()); err != nil {
			return nil, err
		}
		src := &CompletedEvents{EventOwner: *owner}
		r := completedRelation(src, f.Pos(), f.Alias)
		if err := sc.add(r, f.Pos()); err != nil {
			return nil, err
		}
		src.As = r.nameText()
		src.AsIdent = r.nameIdent()
		return src, nil
	}
}

func completedRelation(src *CompletedEvents, at int, alias *syntax.Ident) *relation {
	sys := catalog.CompletedSystemColumns()
	cols := make([]Column, 0, len(sys)+1)
	colIDs := make([]dberr.Ident, 0, len(sys)+1)
	for _, c := range sys {
		cols = append(cols, Column{Name: c.Name, Type: c.Type})
		colIDs = append(colIDs, nameIdent("column", c.Name))
	}
	if src.Events.HasTenant() {
		pos, _ := src.Events.ColumnIndex(src.Events.TenantColumn)
		tc := src.Events.Columns[pos]
		cols = append(cols, Column{Name: tc.Name, Type: tc.Type})
		colIDs = append(colIDs, dberr.IdentOf(tc))
	}
	nameID := nameIdent("object", src.Object)
	qualifiers := []qualifier{{name: src.Object}}
	if alias != nil {
		nameID = dberr.IdentOf(alias)
		qualifiers = []qualifier{{name: alias.Name}}
	}
	// schema and object make an unknown-column error name the column under the
	// canonical catalog object. The links and payload columns of the events are
	// omitted: a completed event record keeps neither.
	return &relation{
		name:       opt.Some(nameID),
		schema:     src.Schema,
		object:     src.Object,
		columns:    cols,
		colIDs:     colIDs,
		qualifiers: qualifiers,
		at:         at,
	}
}
