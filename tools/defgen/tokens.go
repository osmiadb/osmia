package main

import (
	"bytes"
	"fmt"
)

// tableNames are the identifiers of the Go code that a tokenTable declares
// for its list, other than Cases and the methods of the token.
type tableNames struct {
	count, newTable, table string
}

// defaultTableNames are the names of tableNames in a package where no item
// and no other code of the list takes them.
var defaultTableNames = tableNames{count: "Count", newTable: "NewTable", table: "Table"}

// casesIdent is the identifier of the struct that has one field for each
// item of a list.
const casesIdent = "Cases"

// tokenTable is the Go code that every list of tokens shares. A token is a
// struct of the unexported field i, the place of the item in the list from
// 1, so that code outside the package makes only the zero value. The code
// gives the number of the items, a struct with one field for each item that
// exhaustruct makes each literal fill, a table from the token to a value,
// and the method Match, which picks the field of the token.
type tokenTable struct {
	names tableNames
	// token is the type of the token, such as Type, and recv the name of
	// its receiver, such as t.
	token, recv string
	// item and items name one item and the items of the list, such as
	// "type" and "types".
	item, items string
	// entries is the array that holds one entry for each item, after the
	// entry of the zero token, and entry its type.
	entries, entry string
	// identName is the field of an entry that IdentName returns, and
	// identDoc what it is, such as "the name of the type".
	identName, identDoc string
	// idents are the Go identifiers of the items, in the order of the list.
	idents []string
}

// reserved returns the identifiers that the code declares in the package of
// the list, which no item can take.
func (t tokenTable) reserved() []string {
	return []string{t.names.count, casesIdent, t.names.newTable, t.names.table}
}

// write writes the Go code to b.
func (t tokenTable) write(b *bytes.Buffer) {
	p := func(format string, args ...any) { fmt.Fprintf(b, format, args...) }
	n, tbl, newTbl := t.names.count, t.names.table, t.names.newTable
	p("// %s is the number of the %s of the list.\nconst %s = %d\n\n", n, t.items, n, len(t.idents))
	p("// %s has one entry for each %s, after the entry of the zero %s.\n", t.entries, t.item, t.token)
	p("var _ *[%s + 1]%s = &%s\n\n", n, t.entry, t.entries)

	p("// IdentName returns %s.\n// An error or a log line names the %s with it.\n", t.identDoc, t.item)
	p("func (%s %s) IdentName() string { return %s[%s.i].%s }\n\n", t.recv, t.token, t.entries, t.recv, t.identName)

	p("// %s holds one value of V for each %s of the list. exhaustruct fails on\n", casesIdent, t.item)
	p("// a literal of it that does not set every field, so a new %s of the list\n", t.item)
	p("// does not compile until each literal gives its value.\n//\n//exhaustruct:enforce\n")
	p("type %s[V any] struct {\n", casesIdent)
	for _, id := range t.idents {
		p("\t%s V\n", id)
	}
	p("}\n\n")

	p("// %s holds one value of V for each %s of the list.\n", tbl, t.item)
	p("type %s[V any] struct {\n\tv [%s + 1]V\n}\n\n", tbl, n)
	p("// %s returns the table of the values of c.\n", newTbl)
	p("func %s[V any](c %s[V]) %s[V] {\n\treturn %s[V]{v: [%s + 1]V{\n", newTbl, casesIdent, tbl, tbl, n)
	for i, id := range t.idents {
		p("\t\t%d: c.%s,\n", i+1, id)
	}
	p("\t}}\n}\n\n")
	p("// Get returns the value of the %s %s, or the zero V for the zero %s.\n", t.item, t.recv, t.token)
	p("func (tb %s[V]) Get(%s %s) V { return tb.v[%s.i] }\n\n", tbl, t.recv, t.token, t.recv)

	p("// Match returns the field of c for the %s %s, or the zero R for the zero\n// %s.\n", t.item, t.recv, t.token)
	p("func (%s %s) Match[R any](c %s[R]) R {\n\tswitch %s.i {\n", t.recv, t.token, casesIdent, t.recv)
	for i, id := range t.idents {
		p("\tcase %d:\n\t\treturn c.%s\n", i+1, id)
	}
	p("\t}\n\tvar zero R\n\treturn zero\n}\n\n")
}
