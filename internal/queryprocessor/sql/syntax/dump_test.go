package syntax

import (
	"fmt"
	"strings"
)

// dump writes a node as an S-expression, so that a test can compare a tree
// with one line of text.
func dump(n any) string {
	var b strings.Builder
	dumpTo(&b, n)
	return b.String()
}

func dumpTo(b *strings.Builder, n any) {
	w := func(format string, args ...any) { fmt.Fprintf(b, format, args...) }
	list := func(name string, items ...any) {
		w("(%s", name)
		for _, it := range items {
			b.WriteByte(' ')
			dumpTo(b, it)
		}
		b.WriteByte(')')
	}
	switch n := n.(type) {
	case nil:
		w("nil")
	case string:
		w("%s", n)
	case *Ident:
		if n.Quoted {
			w("%q", n.Name)
		} else {
			w("%s", n.Name)
		}
	case *ObjectName:
		if n.Schema != nil {
			dumpTo(b, n.Schema)
			b.WriteByte('.')
		}
		dumpTo(b, n.Name)
	case *Literal:
		switch n.Kind {
		case LiteralString:
			w("'%s'", n.Text)
		case LiteralBytes:
			w("x'%s'", n.Text)
		case LiteralNull:
			w("NULL")
		case LiteralInt, LiteralDecimal, LiteralFloat, LiteralBool:
			w("%s", n.Text)
		}
	case *TypedLiteral:
		w("(%s '%s')", typeName(n.Type), n.Text)
	case *Param:
		if n.Name != "" {
			w("$%s", n.Name)
		} else {
			w("?%d", n.Index)
		}
	case *ColumnRef:
		for i, part := range n.Parts {
			if i > 0 {
				b.WriteByte('.')
			}
			dumpTo(b, part)
		}
	case *Unary:
		list(map[UnaryOp]string{OpNeg: "neg", OpNot: "not"}[n.Op], n.X)
	case *Binary:
		list(binaryNames[n.Op], n.L, n.R)
	case *Fold:
		// A Fold prints as the left-deep tree of its steps: a + b - c
		// prints as (- (+ a b) c).
		for i := len(n.Steps) - 1; i >= 0; i-- {
			w("(%s ", binaryNames[n.Steps[i].Op])
		}
		dumpTo(b, n.First)
		for _, s := range n.Steps {
			b.WriteByte(' ')
			// The other operators keep their right operand in Y.
			//exhaustive:ignore
			switch s.Op {
			case OpField:
				dumpTo(b, s.Name)
			case OpProject:
				w("(%s)", dumpProjectItems(s.Project))
			default:
				dumpTo(b, s.Y)
			}
			b.WriteByte(')')
		}
	case *Chain:
		items := make([]any, len(n.Terms))
		for i, t := range n.Terms {
			items[i] = t
		}
		list(map[ChainOp]string{OpAnd: "and", OpOr: "or", OpConcat: "||"}[n.Op], items...)
	case *IsNull:
		list(not(n.Not, "is-null"), n.X)
	case *Between:
		list(not(n.Not, "between"), n.X, n.Low, n.High)
	case *In:
		if n.Query != nil {
			list(not(n.Not, "in"), n.X, n.Query)
			return
		}
		items := []any{n.X}
		for _, e := range n.List {
			items = append(items, e)
		}
		list(not(n.Not, "in"), items...)
	case *Like:
		if n.Escape != nil {
			list(not(n.Not, "like"), n.X, n.Pattern, n.Escape)
			return
		}
		list(not(n.Not, "like"), n.X, n.Pattern)
	case *Case:
		items := []any{n.Operand}
		for _, wh := range n.Whens {
			items = append(items, wh.Cond, wh.Then)
		}
		items = append(items, n.Else)
		list("case", items...)
	case *Cast:
		list("cast", n.X, n.Type)
	case *Call:
		items := []any{}
		if n.Star {
			items = append(items, "*")
		}
		if n.Distinct {
			items = append(items, "distinct")
		}
		for _, a := range n.Args {
			items = append(items, a)
		}
		if n.Filter != nil {
			items = append(items, "(filter "+dump(n.Filter)+")")
		}
		list("call "+n.Name.Name, items...)
	case *Optional:
		list("optional", n.Cond)
	case *Exists:
		list("exists", n.Query)
	case *Subquery:
		list("subquery", n.Query)
	case *ArrayQuery:
		list("array-query", n.Query)
	case *ArrayLit:
		items := []any{}
		for _, e := range n.Elems {
			items = append(items, e)
		}
		list("array", items...)
	case *StructLit:
		items := []any{}
		for _, f := range n.Fields {
			if f.Name != nil {
				items = append(items, "(as "+dump(f.X)+" "+dump(f.Name)+")")
				continue
			}
			items = append(items, f.X)
		}
		list("struct", items...)
	case *MapLit:
		items := []any{}
		for i := range n.Keys {
			items = append(items, "(=> "+dump(n.Keys[i])+" "+dump(n.Values[i])+")")
		}
		list("map", items...)
	case *Type:
		switch n.Kind {
		case TypeDecimal:
			list(typeName(n.Kind), n.Precision, n.Scale)
		case TypeArray, TypeNullable:
			list(typeName(n.Kind), n.Elem)
		case TypeMap:
			list(typeName(n.Kind), n.Key, n.Elem)
		case TypeNamed:
			list("named", n.Name)
		case TypeStruct:
			var items []any
			for _, f := range n.Fields {
				items = append(items, fmt.Sprintf("(%s %s)", f.Name.Name, dump(f.Type)))
			}
			list(typeName(n.Kind), items...)
		case TypeTimestamp:
			if n.TimeZone != nil {
				list(typeName(n.Kind), n.TimeZone)
				return
			}
			w("%s", typeName(n.Kind))
		case TypeBool, TypeInt64, TypeUint64, TypeFloat64, TypeString, TypeBytes, TypeUUID, TypeDate, TypeInterval, TypeJSON:
			w("%s", typeName(n.Kind))
		}
	case *Query:
		items := []any{}
		if n.CrossTenant {
			items = append(items, "cross-tenant")
		}
		if n.ExcludingFenced {
			items = append(items, "excluding-fenced")
		}
		for _, c := range n.With {
			items = append(items, fmt.Sprintf("(with %s %s)", c.Name.Name, dump(c.Query)))
		}
		for i, s := range n.Selects {
			if i > 0 {
				items = append(items, map[bool]string{false: "union", true: "union-all"}[n.Unions[i-1].All])
			}
			items = append(items, s)
		}
		if n.OrderBy != nil {
			items = append(items, "(order-by "+orderItems(n.OrderBy)+")")
		}
		if sw := n.OrderSwitch; sw != nil {
			swItems := []any{sw.Param}
			if sw.Default != nil {
				swItems = append(swItems, "(default "+dump(sw.Default)+")")
			}
			for _, br := range sw.Branches {
				swItems = append(swItems, "(when "+dump(br.Label)+" "+orderItems(br.OrderBy)+")")
			}
			items = append(items, "(order-by-switch "+dumpList(swItems)+")")
		}
		if n.Limit != nil {
			items = append(items, "(limit "+dump(n.Limit)+")")
		}
		list("query", items...)
	case *Select:
		items := []any{}
		if n.Distinct {
			items = append(items, "distinct")
		}
		items = append(items, selectItems(n.Items))
		if n.From != nil {
			from := []any{n.From.First}
			if n.From.Unnest != nil {
				from = append(from, n.From.Unnest)
			}
			items = append(items, "(from "+dumpList(from)+")")
		}
		if n.Where != nil {
			items = append(items, "(where "+dump(n.Where)+")")
		}
		if n.GroupBy != nil {
			items = append(items, "(group-by "+dumpList(exprs(n.GroupBy))+")")
		}
		if f := n.Fill; f != nil {
			fillItems := []any{f.From, f.To, f.Step}
			if f.TimeZone != nil {
				fillItems = append(fillItems, "(time-zone "+dump(f.TimeZone)+")")
			}
			items = append(items, "(fill "+dumpList(fillItems)+")")
		}
		if n.Having != nil {
			items = append(items, "(having "+dump(n.Having)+")")
		}
		list("select", items...)
	case *TableName:
		if n.Alias != nil {
			w("(%s as %s)", dump(n.Name), dump(n.Alias))
			return
		}
		dumpTo(b, n.Name)
	case *TableFunc:
		items := exprs(n.Args)
		if n.Alias != nil {
			s := "as " + dump(n.Alias)
			if len(n.Columns) > 0 {
				cols := make([]string, len(n.Columns))
				for i, col := range n.Columns {
					if col.Type != nil {
						cols[i] = "(" + dump(col.Name) + " " + dump(col.Type) + ")"
					} else {
						cols[i] = dump(col.Name)
					}
				}
				s += " (" + strings.Join(cols, " ") + ")"
			}
			items = append(items, s)
		}
		list("func "+n.Name.Name, items...)
	case *Insert:
		items := []any{}
		if n.Table != nil {
			items = append(items, n.Table)
		} else {
			items = append(items, "(dead-letters "+dump(n.DeadLetters)+")")
		}
		if n.Columns != nil {
			items = append(items, "(columns "+dumpList(idents(n.Columns))+")")
		}
		for _, row := range n.Values {
			items = append(items, "(values "+dumpList(exprs(row))+")")
		}
		if n.Query != nil {
			items = append(items, n.Query)
		}
		if c := n.OnConflict; c != nil {
			s := "(on-conflict"
			if c.Columns != nil {
				s += " (" + dumpList(idents(c.Columns)) + ")"
			}
			if c.DoNothing {
				s += " nothing"
			} else {
				s += " " + assignments(c.Set)
			}
			if c.Where != nil {
				s += " (where " + dump(c.Where) + ")"
			}
			items = append(items, s+")")
		}
		items = appendTail(items, n.Returning, n.InBackground)
		list("insert", items...)
	case *Update:
		items := []any{n.Table, assignments(n.Set)}
		if n.Where != nil {
			items = append(items, "(where "+dump(n.Where)+")")
		}
		items = appendTail(items, n.Returning, n.InBackground)
		list("update", items...)
	case *Delete:
		items := []any{}
		if n.Table != nil {
			items = append(items, n.Table)
		} else {
			dl := "(dead-letters " + dump(n.DeadLetters)
			if n.Alias != nil {
				dl += " as " + dump(n.Alias)
			}
			items = append(items, dl+")")
		}
		if n.Where != nil {
			items = append(items, "(where "+dump(n.Where)+")")
		}
		if n.Limit != nil {
			items = append(items, "(limit "+dump(n.Limit)+")")
		}
		items = appendTail(items, n.Returning, n.InBackground)
		list("delete", items...)
	case *AlterTable:
		head := "alter-table"
		if n.Trail {
			head = "alter-trail"
		}
		list(head, n.Name, dumpAlter(n))
	case *CreateTable:
		items := []any{}
		if n.IfNotExists {
			items = append(items, "if-not-exists")
		}
		items = append(items, n.Name)
		for _, c := range n.Columns {
			items = append(items, dumpColumn(c))
		}
		for _, c := range n.Constraints {
			items = append(items, dumpConstraint(c))
		}
		for _, ix := range n.Indexes {
			items = append(items, "(index "+dump(ix.Column)+")")
		}
		for _, l := range n.Links {
			items = append(items, dumpLink(l))
		}
		for range n.Shares {
			items = append(items, "shared")
		}
		for _, k := range n.TenantKeys {
			items = append(items, "(tenant-key "+dump(k)+")")
		}
		for _, k := range n.TimeIndexes {
			items = append(items, "(time-index "+dump(k)+")")
		}
		for _, k := range n.TimeKeys {
			items = append(items, "(time-key "+dump(k)+")")
		}
		for _, cols := range n.DedupKeys {
			items = append(items, "(dedup-key "+dumpList(idents(cols))+")")
		}
		for _, k := range n.SubjectKeys {
			items = append(items, "(subject-key "+dump(k)+")")
		}
		for _, ttl := range n.InTupleTTLs {
			items = append(items, "(ttl "+dump(ttl)+")")
		}
		if n.Settings != nil {
			items = append(items, "(with "+settings(n.Settings)+")")
		}
		if n.TTL != nil {
			items = append(items, "(ttl "+dump(n.TTL)+")")
		}
		if n.Trail {
			list("create-trail", items...)
			break
		}
		if n.AppendOnly {
			list("create-append-only-table", items...)
			break
		}
		list("create-table", items...)
	case *DropTable:
		items := []any{}
		if n.IfExists {
			items = append(items, "if-exists")
		}
		items = append(items, n.Name)
		if n.Cascade {
			items = append(items, "cascade")
		}
		head := "drop-table"
		if n.Trail {
			head = "drop-trail"
		}
		list(head, items...)
	case *CreateSchema:
		items := []any{}
		if n.IfNotExists {
			items = append(items, "if-not-exists")
		}
		list("create-schema", append(items, n.Name)...)
	case *DropSchema:
		items := []any{}
		if n.IfExists {
			items = append(items, "if-exists")
		}
		items = append(items, n.Name)
		if n.Cascade {
			items = append(items, "cascade")
		}
		list("drop-schema", items...)
	case *CreateType:
		items := []any{}
		if n.IfNotExists {
			items = append(items, "if-not-exists")
		}
		head := "create-type"
		if n.Tenant {
			head = "create-tenant-type"
		}
		list(head, append(items, n.Name, n.Base)...)
	case *DropType:
		items := []any{}
		if n.IfExists {
			items = append(items, "if-exists")
		}
		items = append(items, n.Name)
		if n.Cascade {
			items = append(items, "cascade")
		}
		list("drop-type", items...)
	case *TruncateTable:
		head := "truncate-table"
		if n.Trail {
			head = "truncate-trail"
		}
		list(head, n.Table)
	case *PurgeTenant:
		items := []any{}
		if n.Tenant != nil {
			items = append(items, n.Tenant)
		}
		if n.Force {
			items = append(items, "force")
		}
		list("purge-tenant", items...)
	case *CreateStream:
		items := []any{}
		if n.IfNotExists {
			items = append(items, "if-not-exists")
		}
		items = append(items, n.Name)
		for _, c := range n.Columns {
			items = append(items, dumpColumn(c))
		}
		for _, c := range n.Constraints {
			items = append(items, dumpConstraint(c))
		}
		for _, ix := range n.Indexes {
			items = append(items, "(index "+dump(ix.Column)+")")
		}
		for _, l := range n.Links {
			items = append(items, dumpLink(l))
		}
		for range n.Shares {
			items = append(items, "shared")
		}
		for _, k := range n.TenantKeys {
			items = append(items, "(tenant-key "+dump(k)+")")
		}
		for _, k := range n.TimeIndexes {
			items = append(items, "(time-index "+dump(k)+")")
		}
		for _, k := range n.TimeKeys {
			items = append(items, "(time-key "+dump(k)+")")
		}
		for _, cols := range n.DedupKeys {
			items = append(items, "(dedup-key "+dumpList(idents(cols))+")")
		}
		for _, k := range n.SubjectKeys {
			items = append(items, "(subject-key "+dump(k)+")")
		}
		if n.WithSettings {
			items = append(items, "(with "+settings(n.Settings)+")")
		} else if n.Settings != nil {
			items = append(items, settings(n.Settings))
		}
		if n.TTL != nil {
			items = append(items, "(ttl "+dump(n.TTL)+")")
		}
		list("create-stream", items...)
	case *AlterStream:
		if n.Alter != nil {
			list("alter-stream", n.Name, dumpAlter(n.Alter))
			break
		}
		list("alter-stream", n.Name, settings(n.Settings))
	case *DropStream:
		items := []any{}
		if n.IfExists {
			items = append(items, "if-exists")
		}
		items = append(items, n.Name)
		if n.Cascade {
			items = append(items, "cascade")
		}
		list("drop-stream", items...)
	case *CreateConsumer:
		items := []any{}
		if n.IfNotExists {
			items = append(items, "if-not-exists")
		}
		items = append(items, n.Name, "(on "+dump(n.Stream)+")")
		switch n.StartAt {
		case ConsumerStartNone:
		case ConsumerStartEarliest:
			items = append(items, "(start-at earliest)")
		case ConsumerStartLatest:
			items = append(items, "(start-at latest)")
		case ConsumerStartTimestamp:
			items = append(items, "(start-at (timestamp "+dump(n.StartValue)+"))")
		}
		if n.WithSettings {
			items = append(items, "(with "+settings(n.Settings)+")")
		} else if n.Settings != nil {
			items = append(items, settings(n.Settings))
		}
		list("create-consumer", items...)
	case *AlterConsumer:
		list("alter-consumer", n.Name, settings(n.Settings))
	case *DropConsumer:
		items := []any{}
		if n.IfExists {
			items = append(items, "if-exists")
		}
		items = append(items, n.Name)
		if n.Cascade {
			items = append(items, "cascade")
		}
		list("drop-consumer", items...)
	case *TruncateStream:
		list("truncate-stream", n.Stream)
	case *Emit:
		items := []any{}
		if n.Async {
			items = append(items, "async")
		}
		items = append(items, n.Stream)
		if n.Type != nil {
			items = append(items, "(type "+dump(n.Type)+")")
		}
		if n.Columns != nil {
			items = append(items, "(columns "+dumpList(idents(n.Columns))+")")
		}
		for _, row := range n.Values {
			items = append(items, "(values "+dumpList(exprs(row))+")")
		}
		if n.OrderingKey != nil {
			items = append(items, "(ordering-key "+dump(n.OrderingKey)+")")
		}
		if n.Headers != nil {
			items = append(items, "(headers "+dump(n.Headers)+")")
		}
		if n.Payload != nil {
			items = append(items, "(payload "+dump(n.Payload)+")")
		}
		if v := n.Visibility; v != nil {
			s := "(visible-" + map[bool]string{false: "at", true: "after"}[v.After] + " " + dump(v.Time)
			if v.Named != nil {
				s += " (named " + dump(v.Named) + ")"
			}
			switch v.OnConflict {
			case ConflictIgnore:
				s += " on-conflict-ignore"
			case ConflictReject:
				s += " on-conflict-reject"
			}
			items = append(items, s+")")
		}
		if n.From != nil {
			from := []any{n.From.First}
			if n.From.Unnest != nil {
				from = append(from, n.From.Unnest)
			}
			items = append(items, "(from "+dumpList(from)+")")
		}
		if n.Where != nil {
			items = append(items, "(where "+dump(n.Where)+")")
		}
		if n.OrderBy != nil {
			items = append(items, "(order-by "+orderItems(n.OrderBy)+")")
		}
		items = appendTail(items, n.Returning, false)
		list("emit", items...)
	case *Cancel:
		switch {
		case n.On && n.Name != nil:
			list("cancel", "(on "+dump(n.Stream)+")", "(named "+dump(n.Name)+")")
		case n.On:
			list("cancel", "(on "+dump(n.Stream)+")", "(receipt "+dump(n.Receipt)+")")
		case n.Stream != nil && n.Name != nil:
			list("cancel", n.Stream, "(named "+dump(n.Name)+")")
		default:
			list("cancel", n.Receipt)
		}
	case *Settle:
		items := []any{}
		if n.Consumer != nil {
			items = append(items, "(on "+dump(n.Consumer)+")")
		}
		items = append(items, n.Receipt)
		if n.Delay != nil {
			items = append(items, "(delay "+dump(n.Delay)+")")
		}
		if n.Reason != nil {
			items = append(items, "(reason "+dump(n.Reason)+")")
		}
		list(strings.ToLower(n.Kind().Name()), items...)
	case *RedriveConsumer:
		items := []any{}
		if n.DeadLetters != nil {
			dl := "(dead-letters " + dump(n.DeadLetters)
			if n.Alias != nil {
				dl += " as " + dump(n.Alias)
			}
			items = append(items, dl+")")
		} else {
			items = append(items, n.Consumer)
		}
		if n.Where != nil {
			items = append(items, "(where "+dump(n.Where)+")")
		}
		if n.Limit != nil {
			items = append(items, "(limit "+dump(n.Limit)+")")
		}
		items = appendTail(items, n.Returning, false)
		if n.DeadLetters != nil {
			list("redrive", items...)
		} else {
			list("redrive-consumer", items...)
		}
	case *SeekConsumer:
		var to string
		switch n.To {
		case SeekEarliest:
			to = "earliest"
		case SeekLatest:
			to = "latest"
		case SeekTimestamp:
			to = "(timestamp " + dump(n.Value) + ")"
		case SeekSeq:
			to = "(seq " + dump(n.Value) + ")"
		}
		list("seek-consumer", n.Consumer, to)
	case *Explain:
		list("explain", n.Statement)
	case *Unparsed:
		w("(unparsed %s)", n.Kind())
	default:
		panic(fmt.Sprintf("dump: unknown node %T", n))
	}
}

// dumpColumn returns the dump of the definition of a column.
func dumpColumn(c *ColumnDef) string {
	s := "(column " + dump(c.Name) + " " + dump(c.Type)
	switch {
	case c.Default != nil:
		s += " (default " + dump(c.Default) + ")"
	case c.AutoIncrement:
		s += " auto-increment"
	case c.Generated != nil:
		s += " (stored " + dump(c.Generated) + ")"
	}
	if c.TTL != nil {
		s += " (ttl " + dump(c.TTL) + " " + dump(c.TTLSet) + ")"
	}
	return s + ")"
}

// dumpConstraint returns the dump of a constraint.
func dumpConstraint(c *Constraint) string {
	s := "(" + map[ConstraintKind]string{ConstraintPrimaryKey: "primary-key", ConstraintUnique: "unique", ConstraintCheck: "check"}[c.Kind]
	if c.Name != nil {
		s += " " + dump(c.Name)
	}
	if c.Check != nil {
		s += " " + dump(c.Check)
	} else {
		s += " (" + dumpList(idents(c.Columns)) + ")"
	}
	return s + ")"
}

// dumpAlter returns the dump of the action of an ALTER TABLE, with
// in-background after it when the statement has IN BACKGROUND.
func dumpAlter(n *AlterTable) string {
	path := func() string {
		names := make([]string, len(n.Field))
		for i, f := range n.Field {
			names[i] = dump(f)
		}
		return strings.Join(names, ".")
	}
	var s string
	switch n.Action {
	case AlterAddColumn:
		s = "(add-column " + dumpColumn(n.ColumnDef) + ")"
	case AlterDropColumn:
		s = "(drop-column " + dump(n.Column) + ")"
	case AlterRenameTable:
		s = "(rename-to " + dump(n.NewName) + ")"
	case AlterRenameColumn:
		s = "(rename-column " + dump(n.Column) + " " + dump(n.NewName) + ")"
	case AlterSetDefault:
		s = "(set-default " + dump(n.Column) + " " + dump(n.Default) + ")"
	case AlterDropDefault:
		s = "(drop-default " + dump(n.Column) + ")"
	case AlterSetDataType:
		s = "(set-data-type " + dump(n.Column) + " " + dump(n.Type) + ")"
	case AlterDropExpression:
		s = "(drop-expression " + dump(n.Column) + ")"
	case AlterAddField:
		s = "(add-field " + dump(n.Column) + " " + path() + " " + dump(n.Type) + ")"
	case AlterRenameField:
		s = "(rename-field " + dump(n.Column) + " " + path() + " " + dump(n.NewName) + ")"
	case AlterDropField:
		s = "(drop-field " + dump(n.Column) + " " + path() + ")"
	case AlterSetColumnTTL:
		s = "(set-column-ttl " + dump(n.Column) + " " + dump(n.TTL) + " " + dump(n.TTLSet) + ")"
	case AlterDropColumnTTL:
		s = "(drop-column-ttl " + dump(n.Column) + ")"
	case AlterAddIndex:
		s = "(add-index " + dump(n.Column) + ")"
	case AlterDropIndex:
		s = "(drop-index " + dump(n.Column) + ")"
	case AlterRebuildIndex:
		s = "(rebuild-index " + dump(n.Column) + ")"
	case AlterAddConstraint:
		s = "(add " + dumpConstraint(n.Constraint) + ")"
	case AlterDropConstraint:
		s = "(drop-constraint " + dump(n.ConstraintName) + ")"
	case AlterRebuildConstraint:
		s = "(rebuild-constraint " + dump(n.ConstraintName) + ")"
	case AlterSetTTL:
		s = "(set-ttl " + dump(n.TTL) + ")"
	case AlterDropTTL:
		s = "(drop-ttl)"
	case AlterAddLink:
		s = "(add " + dumpLink(n.Link) + ")"
	case AlterDropLink:
		s = "(drop-link " + dump(n.LinkName) + ")"
	case AlterSetSettings:
		s = settings(n.Settings)
	default:
		panic(fmt.Sprintf("dump: unknown action %d of ALTER TABLE", n.Action))
	}
	if n.InBackground {
		s += " in-background"
	}
	return s
}

var binaryNames = map[BinaryOp]string{
	OpAdd: "+", OpSub: "-", OpMul: "*", OpDiv: "/", OpMod: "%",
	OpEq: "=", OpNe: "!=", OpLt: "<", OpLe: "<=", OpGt: ">", OpGe: ">=",
	OpDistinct: "distinct-from", OpNotDistinct: "not-distinct-from",
	OpJSON: "->", OpJSONText: "->>", OpIndex: "index", OpField: ".", OpProject: "project",
}

func dumpLink(l *LinkDef) string {
	s := "(link " + dump(l.Name) + " (" + dumpList(idents(l.Columns)) + ") " + dump(l.Target)
	if l.Enforced {
		s += " enforced"
	}
	return s + ")"
}

func dumpProjectItems(list []*ProjectItem) string {
	s := make([]string, len(list))
	for i, it := range list {
		parts := make([]string, len(it.Parts))
		for j, p := range it.Parts {
			parts[j] = dump(p)
		}
		item := strings.Join(parts, ".")
		if len(it.Items) > 0 {
			item += ".(" + dumpProjectItems(it.Items) + ")"
		}
		if it.Alias != nil {
			item = "(as " + item + " " + dump(it.Alias) + ")"
		}
		s[i] = item
	}
	return strings.Join(s, " ")
}

func not(n bool, name string) string {
	if n {
		return "not-" + name
	}
	return name
}

func typeName(k TypeKind) string {
	for name, kind := range typeNames {
		if kind == k {
			return name
		}
	}
	return "?"
}

func dumpList(items []any) string {
	s := make([]string, len(items))
	for i, it := range items {
		s[i] = dump(it)
	}
	return strings.Join(s, " ")
}

func exprs(list []Expr) []any {
	items := make([]any, len(list))
	for i, e := range list {
		items[i] = e
	}
	return items
}

func idents(list []*Ident) []any {
	items := make([]any, len(list))
	for i, e := range list {
		items[i] = e
	}
	return items
}

func selectItems(list []*SelectItem) string {
	s := make([]string, len(list))
	for i, it := range list {
		switch {
		case it.Star && it.Table != nil:
			s[i] = dump(it.Table) + ".*"
		case it.Star:
			s[i] = "*"
		case it.Alias != nil:
			s[i] = dump(it.Expr) + " as " + dump(it.Alias)
		default:
			s[i] = dump(it.Expr)
		}
	}
	return "[" + strings.Join(s, ", ") + "]"
}

func assignments(list []*Assignment) string {
	s := make([]string, len(list))
	for i, a := range list {
		if a.Optional {
			s[i] = "(optional " + dump(a.Column) + " = " + dump(a.Value) + ")"
		} else {
			s[i] = dump(a.Column) + " = " + dump(a.Value)
		}
	}
	return "(set " + strings.Join(s, ", ") + ")"
}

func appendTail(items []any, returning []*SelectItem, background bool) []any {
	if returning != nil {
		items = append(items, "(returning "+selectItems(returning)+")")
	}
	if background {
		items = append(items, "in-background")
	}
	return items
}

func orderItems(list []*OrderItem) string {
	order := make([]string, len(list))
	for i, o := range list {
		s := dump(o.Expr)
		if o.Desc {
			s += " desc"
		}
		switch o.Nulls {
		case NullsFirst:
			s += " nulls-first"
		case NullsLast:
			s += " nulls-last"
		}
		order[i] = s
	}
	return strings.Join(order, ", ")
}

func settings(list []*Setting) string {
	s := make([]string, len(list))
	for i, st := range list {
		s[i] = dump(st.Name) + " = " + dump(st.Value)
	}
	return "(settings " + strings.Join(s, ", ") + ")"
}
