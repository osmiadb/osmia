// Package emitgo generates Go source files under internal/gen/defs and
// internal/format/keyspace from an immutable validated model.Bundle.
//
// Invariants:
//   - Emit performs no filesystem reads and mutates no state in Bundle.
//   - All generated Go code passes go/format.Source before being returned.
//   - Keyspace codec package placement is owned solely by keyspace.go.
package emitgo

import (
	"bytes"
	"fmt"
	"go/format"
	"maps"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/tools/defgen/internal/model"
)

// ListGoDir holds the generated Go package of each definition list.
const ListGoDir = "internal/gen/defs"

// Emit renders every Go output file for b, keyed by slash-separated repo path.
func Emit(b *model.Bundle) (map[string][]byte, error) {
	out := map[string][]byte{}
	add := func(files map[string][]byte, err error) error {
		if err != nil {
			return err
		}
		maps.Copy(out, files)
		return nil
	}
	for _, g := range b.Generic() {
		if err := add(emitGenericList(g)); err != nil {
			return nil, err
		}
	}
	if l := b.CLI(); l != nil {
		if err := add(emitCLI(l)); err != nil {
			return nil, err
		}
	}
	if l := b.Events(); l != nil {
		if err := add(emitEvents(l)); err != nil {
			return nil, err
		}
	}
	if l := b.Functions(); l != nil {
		if err := add(emitFunctions(l)); err != nil {
			return nil, err
		}
	}
	if l := b.Keys(); l != nil {
		if err := add(emitKeys(l)); err != nil {
			return nil, err
		}
	}
	if l := b.Metrics(); l != nil {
		if err := add(emitMetricsRegistry(l)); err != nil {
			return nil, err
		}
	}
	if l := b.Operators(); l != nil {
		if err := add(emitOperators(l)); err != nil {
			return nil, err
		}
	}
	if l := b.Reasons(); l != nil {
		if err := add(emitReasons(l)); err != nil {
			return nil, err
		}
	}
	if l := b.ReservedWords(); l != nil {
		if err := add(emitReservedWords(l)); err != nil {
			return nil, err
		}
	}
	if l := b.ServerExitCodes(); l != nil {
		if err := add(emitServerExitCodes(l)); err != nil {
			return nil, err
		}
	}
	if l := b.ServerFlags(); l != nil {
		if err := add(emitServerFlags(l)); err != nil {
			return nil, err
		}
	}
	if l := b.SQLTypes(); l != nil {
		if err := add(emitSQLTypes(l)); err != nil {
			return nil, err
		}
	}
	if l := b.Statements(); l != nil {
		if err := add(emitStatements(l)); err != nil {
			return nil, err
		}
	}
	if l := b.StorageFixed(); l != nil {
		if err := add(emitStorageFixed(l)); err != nil {
			return nil, err
		}
	}
	if l := b.SystemViews(); l != nil {
		if err := add(emitSystemViews(l)); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func formatGo(p string, src []byte) ([]byte, error) {
	out, err := format.Source(src)
	if err != nil {
		return nil, fmt.Errorf("format the Go code for %s: %w", p, err)
	}
	return out, nil
}

func goStrings(ss []string) string {
	if len(ss) == 0 {
		return "nil"
	}
	quoted := make([]string, len(ss))
	for i, s := range ss {
		quoted[i] = strconv.Quote(s)
	}
	return "[]string{" + strings.Join(quoted, ", ") + "}"
}

func argGoValue(a model.ArgRef) string {
	switch a := a.(type) {
	case model.ArgRuleRef:
		return "sqltypes.ArgByRule(sqltypes." + a.Rule().Ident() + ")"
	case model.ArgTypeRef:
		return "sqltypes.ArgOf(sqltypes." + a.Type().Ident() + ")"
	default:
		panic(fmt.Sprintf("unexpected model.ArgRef %T", a))
	}
}

func resultGoValue(r model.ResultRef) string {
	switch r := r.(type) {
	case model.ResultRuleRef:
		return fmt.Sprintf("sqltypes.ResultByRule(sqltypes.%s, %t)", r.Rule().Ident(), r.Nullable())
	case model.ResultTypeRef:
		return fmt.Sprintf("sqltypes.ResultOf(sqltypes.%s, %t)", r.Type().Ident(), r.Nullable())
	default:
		panic(fmt.Sprintf("unexpected model.ResultRef %T", r))
	}
}

func writeGoEnum(b *bytes.Buffer, typ, doc string, values []model.EnumText) {
	fmt.Fprintf(b, "// %s\n// The zero value is not one of the values.\ntype %s int32\n\n// The values of %s.\nconst (\n", doc, typ, typ)
	for _, v := range values {
		fmt.Fprintf(b, "\t// %s\n", v.Text())
		for _, line := range v.Doc() {
			fmt.Fprintf(b, "\t// %s\n", line)
		}
		fmt.Fprintf(b, "\t%s %s = %d\n", v.Ident(), typ, v.Number())
	}
	fmt.Fprintf(b, ")\n\n// String returns the name of the value in lower case, or \"\" for a number\n// that is not a value.\nfunc (v %s) String() string {\n\tswitch v {\n", typ)
	for _, v := range values {
		fmt.Fprintf(b, "\tcase %s:\n\t\treturn %q\n", v.Ident(), v.Short())
	}
	b.WriteString("\t}\n\treturn \"\"\n}\n\n")
}

type tokenTable struct {
	names     model.TokenTableNames
	token     string
	recv      string
	item      string
	items     string
	entries   string
	entry     string
	identName string
	identDoc  string
	idents    []string
}

func (t tokenTable) write(b *bytes.Buffer) {
	p := func(format string, args ...any) { fmt.Fprintf(b, format, args...) }
	n, tbl, newTbl := t.names.Count, t.names.Table, t.names.NewTable
	casesIdent := model.CasesIdent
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
