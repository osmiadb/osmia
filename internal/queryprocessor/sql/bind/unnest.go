package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Unnest is the source of the item unnest(arr) of FROM: one row for each
// element of the Array, in the order of the elements. The row has one
// column, the element.
type Unnest struct {
	// Array is the argument. It can read the columns of the items of FROM
	// before the item, and of the levels that enclose the query.
	Array *Expr
}

func (*Unnest) source() {}

// ScheduledEvents is the source of the item scheduled_events(<stream>) of
// FROM: the scheduled events of the Stream, which are committed and not
// visible yet. The row of an event has the columns of access.StreamColumns,
// and then the receipt of the event.
type ScheduledEvents struct {
	Stream Stream
}

func (*ScheduledEvents) source() {}

// tableKernel is the kernel of a signature of a table function: it adds the
// relation of the rows of the call c, the item f of FROM, to the scope sc of
// the binder b, and returns the source of the rows.
type tableKernel func(b *binder, c *call, f *syntax.TableFunc, sc *scope) (Source, error)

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
func (b *binder) tableFunction(f *syntax.TableFunc, sc *scope) (Source, error) {
	name := lowerASCII(f.Name.Name)
	fn, ok := functions.Lookup(name)
	if !ok || fn.Kind() != functions.KindTable {
		//msgcheck:allow the name of a function is a name in the text of the statement, which the rule allows
		return nil, at(dberr.New(reasons.SqlSyntax, fmt.Sprintf("the DB has no function %s in FROM", name)), f.Pos())
	}
	e := &syntax.Call{Name: f.Name, Args: f.Args}
	form, err := callForm(fn, e)
	if err != nil {
		return nil, err
	}
	c, err := b.bindCall(form, e, sc)
	if err != nil {
		return nil, err
	}
	return tableKernels.Of(c.sig)(b, c, f, sc)
}

// Unnest is the kernel of unnest(arr). Its column has the type of the
// elements. The column and the item have the name that AS gives, or else
// the name unnest. The argument reads the item of FROM before the item, so
// that a query can pair each row with the elements of its Array column:
// FROM t, unnest(t.tags) AS tag. An Array that gives no type of its
// elements fails with TYPE_MISMATCH.
func (tableFunctions) Unnest(functions.Signature) tableKernel {
	return func(_ *binder, c *call, f *syntax.TableFunc, sc *scope) (Source, error) {
		x, arg := c.args[0], c.written[0]
		switch {
		case isNull(x.typ):
			return nil, mismatch(arg.Pos(), "unnest takes an Array, and the argument has the type NULL")
		case !x.typ.Complete():
			return nil, mismatch(arg.Pos(), "the Array of unnest does not give the type of its elements; write CAST(<array> AS Array(<type>))")
		}
		r := &relation{name: c.name, columns: []Column{{Name: c.name, Type: x.typ.Elem()}}}
		if f.Alias != nil {
			r.name, r.columns[0].Name = f.Alias.Name, f.Alias.Name
		}
		r.qualifiers = []qualifier{{name: r.name}}
		if err := sc.add(r, f.Pos()); err != nil {
			return nil, err
		}
		return &Unnest{Array: x}, nil
	}
}

// ScheduledEvents is the kernel of scheduled_events(<stream>). The argument
// is the name of a Stream, with or without its namespace, and not an
// expression: another argument fails with TYPE_MISMATCH. The statement uses
// the Stream as FROM <stream> does, and reads the scheduled events of the
// same tenants. The item has the name that AS gives, or else the name
// scheduled_events. receipt is not Nullable: each scheduled event has one.
func (tableFunctions) ScheduledEvents(functions.Signature) tableKernel {
	return func(b *binder, c *call, f *syntax.TableFunc, sc *scope) (Source, error) {
		arg := c.written[0]
		ref, ok := arg.(*syntax.ColumnRef)
		if !ok || len(ref.Parts) > 2 {
			return nil, mismatch(arg.Pos(), "the function "+c.name+" takes the name of a stream as its argument 1, not an expression")
		}
		name := &syntax.ObjectName{Name: ref.Parts[len(ref.Parts)-1]}
		if len(ref.Parts) == 2 {
			name.Schema = ref.Parts[0]
		}
		s, err := b.useStream(name)
		if err != nil {
			return nil, err
		}
		r := &relation{name: c.name, columns: append(streamColumns(), Column{Name: receiptColumn, Type: types.Of(types.String)}), at: f.Pos()}
		if f.Alias != nil {
			r.name = f.Alias.Name
		}
		r.qualifiers = []qualifier{{name: r.name}}
		if err := sc.add(r, f.Pos()); err != nil {
			return nil, err
		}
		return &ScheduledEvents{Stream: s}, nil
	}
}

// notRead is the kernel of a table function that this server does not run:
// a call of it fails with UNIMPLEMENTED.
func notRead(_ *binder, c *call, _ *syntax.TableFunc, _ *scope) (Source, error) {
	return nil, notBuilt("this server does not run the function " + c.name)
}

func (tableFunctions) DeadLetters(functions.Signature) tableKernel { return notRead }
