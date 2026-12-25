package syntax

import (
	"crypto/sha256"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
)

// MaxNormalizedSQLBytes is the maximum byte length of a NormalizedSQL string.
const MaxNormalizedSQLBytes = 4096

// NormalizedSQL holds a secret-redacted, normalized SQL representation
// truncated on a UTF-8 rune boundary to at most MaxNormalizedSQLBytes bytes.
// It implements dberr.Named; its unexported field is constructed only by
// NormalizeAuditDDL, StatementShape, and StatementShapeOf.
type NormalizedSQL struct {
	s string
}

// Shape holds the full-stream SHA-256 fingerprint and bounded secret-safe
// normalized SQL text of a parsed statement.
type Shape struct {
	Fingerprint ids.StatementFingerprint
	Statement   NormalizedSQL
	Truncated   bool
}

// IdentName returns the normalized SQL text for errors and audit logs.
func (n NormalizedSQL) IdentName() string { return n.s }

// String returns the normalized SQL text.
func (n NormalizedSQL) String() string { return n.s }

var builtinFuncNames = sync.OnceValue(func() map[string]bool {
	all := functions.All()
	out := make(map[string]bool, len(all))
	for _, fn := range all {
		out[upperASCII(fn.Name())] = true
	}
	return out
})

var builtinTypeNames = sync.OnceValue(func() map[string]bool {
	all := sqltypes.All()
	out := make(map[string]bool, len(all)+1)
	for _, tp := range all {
		out[upperASCII(tp.Name())] = true
	}
	out["NULLABLE"] = true
	return out
})

var contextualKeywords = map[string]bool{
	"ACK": true, "ADD": true, "AFTER": true, "ALTER": true, "ANY": true,
	"ASYNC": true, "AT": true, "AUTO_INCREMENT": true, "BEGIN": true,
	"BETWEEN": true, "BY": true, "CANCEL": true, "CASCADE": true,
	"CATALOG": true, "COLUMN": true, "COMMIT": true, "CONFLICT": true,
	"CONSUMER": true, "DATA": true, "DEFER": true, "DELAY": true,
	"DELETE": true, "DELIVERY": true, "DROP": true, "EARLIEST": true,
	"EMIT": true, "ENFORCED": true, "ERROR": true, "ESCAPE": true,
	"EXCLUDING": true, "EXISTS": true, "EXPLAIN": true, "EXPRESSION": true,
	"EXTEND": true, "FENCE": true, "FENCED": true, "FIELD": true,
	"FILL": true, "FILTER": true, "FIRST": true, "FORCE": true,
	"GLOBAL": true, "HEADERS": true, "IF": true, "IGNORE": true, "INDEX": true,
	"INSERT": true, "JOB": true, "KEY": true, "KILL": true, "LAST": true,
	"LATEST": true, "LINK": true, "NAK": true, "NAMED": true,
	"NOTHING": true, "NULLS": true, "ONLY": true, "OPTIONAL": true,
	"ORDERING": true, "OUTBOX": true, "PAUSE": true, "PURGE": true,
	"QUERY": true, "QUEUE": true, "READ": true, "REASON": true, "REBUILD": true,
	"RECEIPT": true, "REDRIVE": true, "REJECT": true, "RENAME": true,
	"REPLACE": true, "RESUME": true, "REVOKE": true, "ROLE": true,
	"ROLLBACK": true, "ROW": true, "SCHEDULE": true, "SCHEDULED": true,
	"SCHEMA": true, "SEEK": true, "SEQ": true, "SET": true,
	"SHARED": true, "SKIP": true, "START": true, "STEP": true,
	"STORED": true, "STREAM": true, "STRUCT": true, "SWITCH": true,
	"TENANT": true, "TERM": true, "TIME": true, "TIMESTAMP": true,
	"TOKEN": true, "TRIGGER": true, "TRUNCATE": true, "TTL": true,
	"TYPE": true, "UNFENCE": true, "UPDATE": true, "VALUES": true,
	"WATCH": true, "ZONE": true,
}

type shapeInfo struct {
	literalOffsets     map[int]bool
	typedLiteralStarts map[int]bool
	userIdents         map[int]bool
	builtinCalls       map[int]bool
}

type tokenReplacement struct {
	endIdx int
	text   string
	kind   tokenKind
}

// StatementShape returns a secret-safe normalized shape for parsed:
//   - Literals become '?'; typed literals become a single '?'; named
//     parameters, TRUE, FALSE, and NULL are kept (keywords uppercased).
//   - IN (...) and ARRAY[...] lists containing only literals and parameters
//     collapse to '?, ...' regardless of element count.
//   - Consecutive identical-shape tuples in INSERT ... VALUES (including
//     dead_letters) and EMIT ... VALUES collapse to '...' from the second
//     tuple onward.
//   - Keywords (including contextual keywords), builtin function names, and
//     builtin type names are uppercased.
//   - Comments and trailing ';' are removed and tokens are separated by single
//     spaces.
//   - Output is truncated on a UTF-8 rune boundary to MaxNormalizedSQLBytes.
func StatementShape(parsed *Parsed) NormalizedSQL {
	if parsed == nil || parsed.Statement == nil {
		return NormalizedSQL{}
	}
	return truncateNormalized(normalizedShapeString(parsed))
}

// StatementShapeOf returns the SHA-256 fingerprint computed over the full
// untruncated normalized SQL stream together with the UTF-8-bounded normalized
// SQL text and whether bytes were dropped during bounding.
func StatementShapeOf(parsed *Parsed) Shape {
	if parsed == nil || parsed.Statement == nil {
		return Shape{}
	}
	full := normalizedShapeString(parsed)
	fp := ids.StatementFingerprint(sha256.Sum256([]byte(full)))
	stmt, truncated := truncateNormalizedWithFlag(full)
	return Shape{
		Fingerprint: fp,
		Statement:   stmt,
		Truncated:   truncated,
	}
}

func normalizedShapeString(parsed *Parsed) string {
	if _, unparsed := parsed.Statement.(*Unparsed); unparsed {
		return parsed.Statement.Kind().Name()
	}
	tokens, ok := lexTokens(parsed.Text)
	if !ok {
		return parsed.Statement.Kind().Name()
	}
	for len(tokens) > 0 && tokens[len(tokens)-1].kind == tSemicolon {
		tokens = tokens[:len(tokens)-1]
	}
	posToIdx := make(map[int]int, len(tokens))
	for i, t := range tokens {
		posToIdx[t.pos] = i
	}
	info := collectShapeInfo(parsed.Statement)
	repl := map[int]tokenReplacement{}
	// Collapse typed literals (e.g. DATE '2026-01-01') to a single '?'.
	for startPos := range info.typedLiteralStarts {
		idx, ok := posToIdx[startPos]
		if ok && idx+1 < len(tokens) && tokens[idx+1].kind == tString {
			repl[idx] = tokenReplacement{endIdx: idx + 1, text: "?", kind: tInt}
		}
	}
	// Collapse IN (...) and ARRAY[...] lists whose elements are only literals/params.
	Walk(parsed.Statement, func(n Node) WalkAction {
		switch x := n.(type) {
		case *In:
			if x.Query == nil && len(x.List) > 0 && allSimpleListElems(x.List) {
				if openIdx := findInOpenParen(tokens, posToIdx, x.At); openIdx >= 0 {
					if closeIdx := findMatchingClose(tokens, openIdx, tLParen, tRParen); closeIdx > openIdx+1 {
						repl[openIdx+1] = tokenReplacement{endIdx: closeIdx - 1, text: "?, ...", kind: tInt}
					}
				}
			}
		case *ArrayLit:
			if len(x.Elems) > 0 && allSimpleListElems(x.Elems) {
				if arrIdx, ok := posToIdx[x.Pos()]; ok && arrIdx+1 < len(tokens) && tokens[arrIdx+1].kind == tLBracket {
					openIdx := arrIdx + 1
					if closeIdx := findMatchingClose(tokens, openIdx, tLBracket, tRBracket); closeIdx > openIdx+1 {
						repl[openIdx+1] = tokenReplacement{endIdx: closeIdx - 1, text: "?, ...", kind: tInt}
					}
				}
			}
		}
		return WalkContinue
	})
	// Collapse consecutive identical-shape tuples in INSERT/EMIT ... VALUES.
	Walk(parsed.Statement, func(n Node) WalkAction {
		var rows [][]Expr
		switch x := n.(type) {
		case *Insert:
			rows = x.Values
		case *Emit:
			rows = x.Values
		}
		if len(rows) < 2 || len(rows[0]) == 0 {
			return WalkContinue
		}
		valIdx := findValuesBefore(tokens, posToIdx, rows[0][0].Pos())
		if valIdx < 0 {
			return WalkContinue
		}
		spans := findValueTupleSpans(tokens, valIdx+1, len(rows))
		if len(spans) < 2 {
			return WalkContinue
		}
		prevShape := formatShapeRange(parsed.Text, tokens, spans[0][0], spans[0][1], info, repl, true)
		inRepeat := false
		for k := 1; k < len(spans); k++ {
			curShape := formatShapeRange(parsed.Text, tokens, spans[k][0], spans[k][1], info, repl, true)
			if curShape == prevShape {
				if !inRepeat {
					repl[spans[k][0]] = tokenReplacement{endIdx: spans[k][1], text: "...", kind: tIdent}
					inRepeat = true
				} else {
					start := spans[k][0]
					if start > 0 && tokens[start-1].kind == tComma {
						start--
					}
					repl[start] = tokenReplacement{endIdx: spans[k][1], text: "", kind: tDot}
				}
			} else {
				prevShape = curShape
				inRepeat = false
			}
		}
		return WalkContinue
	})
	return formatShapeRange(parsed.Text, tokens, 0, len(tokens)-1, info, repl, true)
}

func isSimpleListElem(e Expr) bool {
	switch x := e.(type) {
	case *Literal, *TypedLiteral, *Param:
		return true
	case *Unary:
		if x.Op == OpNeg {
			_, isLit := x.X.(*Literal)
			return isLit
		}
	}
	return false
}

func allSimpleListElems(list []Expr) bool {
	for _, e := range list {
		if !isSimpleListElem(e) {
			return false
		}
	}
	return true
}

func findInOpenParen(tokens []token, posToIdx map[int]int, inPos int) int {
	idx, ok := posToIdx[inPos]
	if !ok {
		return -1
	}
	if tokens[idx].kind == tKeyword && upperASCII(tokens[idx].text) == "NOT" {
		idx++
	}
	if idx+1 >= len(tokens) || tokens[idx].kind != tKeyword || upperASCII(tokens[idx].text) != "IN" {
		return -1
	}
	if tokens[idx+1].kind != tLParen {
		return -1
	}
	return idx + 1
}

func findMatchingClose(tokens []token, openIdx int, openKind, closeKind tokenKind) int {
	depth := 0
	for i := openIdx; i < len(tokens); i++ {
		k := tokens[i].kind
		if k == openKind {
			depth++
			continue
		}
		if k == closeKind {
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

func findValuesBefore(tokens []token, posToIdx map[int]int, pos int) int {
	idx, ok := posToIdx[pos]
	if !ok {
		return -1
	}
	depth := 0
	for i := idx - 1; i >= 0; i-- {
		k := tokens[i].kind
		if k == tRParen {
			depth++
		} else if k == tLParen && depth > 0 {
			depth--
		} else if (k == tIdent || k == tKeyword) && depth == 0 && upperASCII(tokens[i].text) == "VALUES" {
			return i
		}
	}
	return -1
}

func findValueTupleSpans(tokens []token, start, count int) [][2]int {
	spans := make([][2]int, 0, count)
	i := start
	for len(spans) < count && i < len(tokens) {
		if tokens[i].kind != tLParen {
			return nil
		}
		end := findMatchingClose(tokens, i, tLParen, tRParen)
		if end < 0 {
			return nil
		}
		spans = append(spans, [2]int{i, end})
		i = end + 1
		if len(spans) < count {
			if i >= len(tokens) || tokens[i].kind != tComma {
				return nil
			}
			i++
		}
	}
	return spans
}

func collectShapeInfo(stmt Statement) shapeInfo {
	info := shapeInfo{
		literalOffsets:     map[int]bool{},
		typedLiteralStarts: map[int]bool{},
		userIdents:         map[int]bool{},
		builtinCalls:       map[int]bool{},
	}
	funcs := builtinFuncNames()
	markIdent := func(id *Ident) {
		if id != nil && !id.Quoted {
			info.userIdents[id.Pos()] = true
		}
	}
	markObj := func(obj *ObjectName) {
		if obj == nil {
			return
		}
		markIdent(obj.Schema)
		markIdent(obj.Name)
	}
	markIdents := func(ids []*Ident) {
		for _, id := range ids {
			markIdent(id)
		}
	}
	markSettings := func(settings []*Setting) {
		for _, s := range settings {
			if s != nil {
				markIdent(s.Name)
			}
		}
	}
	markColumnDef := func(col *ColumnDef) {
		if col != nil {
			markIdent(col.Name)
		}
	}
	markConstraint := func(c *Constraint) {
		if c == nil {
			return
		}
		markIdent(c.Name)
		markIdents(c.Columns)
	}
	markLink := func(l *LinkDef) {
		if l == nil {
			return
		}
		markIdent(l.Name)
		markIdents(l.Columns)
		markObj(l.Target)
		markIdents(l.TargetColumns)
	}
	markSchemaElements := func(se SchemaElements) {
		for _, col := range se.Columns {
			markColumnDef(col)
		}
		for _, c := range se.Constraints {
			markConstraint(c)
		}
		for _, idx := range se.Indexes {
			if idx != nil {
				markIdent(idx.Column)
			}
		}
		for _, l := range se.Links {
			markLink(l)
		}
	}
	markSchemaAlteration := func(a *SchemaAlteration) {
		if a == nil {
			return
		}
		markIdent(a.Column)
		markColumnDef(a.ColumnDef)
		markConstraint(a.Constraint)
		markIdent(a.ConstraintName)
		markLink(a.Link)
		markIdent(a.LinkName)
		markIdent(a.NewName)
		markIdents(a.Field)
	}
	Walk(stmt, func(n Node) WalkAction {
		switch x := n.(type) {
		case *Literal:
			if x.Kind != LiteralBool && x.Kind != LiteralNull {
				info.literalOffsets[x.Pos()] = true
			}
		case *TypedLiteral:
			info.typedLiteralStarts[x.Pos()] = true
		case *Call:
			if x.Name != nil && !x.Name.Quoted {
				if funcs[upperASCII(x.Name.Name)] {
					info.builtinCalls[x.Name.Pos()] = true
				} else {
					info.userIdents[x.Name.Pos()] = true
				}
			}
		case *TableFunc:
			if x.Name != nil && !x.Name.Quoted {
				if funcs[upperASCII(x.Name.Name)] {
					info.builtinCalls[x.Name.Pos()] = true
				} else {
					info.userIdents[x.Name.Pos()] = true
				}
			}
			markIdent(x.Alias)
			for _, col := range x.Columns {
				if col != nil {
					markIdent(col.Name)
				}
			}
		case *TableName:
			markObj(x.Name)
			markIdent(x.Alias)
		case *ColumnRef:
			markIdents(x.Parts)
		case *Fold:
			for _, st := range x.Steps {
				markIdent(st.Name)
				var walkProj func([]*ProjectItem)
				walkProj = func(items []*ProjectItem) {
					for _, it := range items {
						if it == nil {
							continue
						}
						markIdents(it.Parts)
						markIdent(it.Alias)
						walkProj(it.Items)
					}
				}
				walkProj(st.Project)
			}
		case *StructLit:
			for _, fd := range x.Fields {
				markIdent(fd.Name)
			}
		case *Type:
			if x.Kind == TypeNamed {
				markObj(x.Name)
			}
			for _, fd := range x.Fields {
				markIdent(fd.Name)
			}
		case *Query:
			for _, cte := range x.With {
				if cte != nil {
					markIdent(cte.Name)
				}
			}
			for _, sel := range x.Selects {
				if sel == nil {
					continue
				}
				for _, it := range sel.Items {
					if it != nil {
						markObj(it.Table)
						markIdent(it.Alias)
					}
				}
			}
		case *Insert:
			markObj(x.Table)
			markIdents(x.Columns)
			if x.OnConflict != nil {
				markIdents(x.OnConflict.Columns)
				for _, a := range x.OnConflict.Set {
					if a != nil {
						markIdent(a.Column)
					}
				}
			}
			for _, it := range x.Returning {
				if it != nil {
					markObj(it.Table)
					markIdent(it.Alias)
				}
			}
		case *Update:
			markObj(x.Table)
			markIdent(x.Alias)
			for _, a := range x.Set {
				if a != nil {
					markIdent(a.Column)
				}
			}
			for _, it := range x.Returning {
				if it != nil {
					markObj(it.Table)
					markIdent(it.Alias)
				}
			}
		case *Delete:
			markObj(x.Table)
			markIdent(x.Alias)
			for _, it := range x.Returning {
				if it != nil {
					markObj(it.Table)
					markIdent(it.Alias)
				}
			}
		case *Emit:
			markObj(x.Stream)
			markIdents(x.Columns)
			for _, it := range x.Returning {
				if it != nil {
					markObj(it.Table)
					markIdent(it.Alias)
				}
			}
		case *Cancel:
			markObj(x.Target)
		case *Settle:
			markObj(x.Target)
		case *ExtendOn:
			markObj(x.Target)
		case *Redrive:
			for _, it := range x.Returning {
				if it != nil {
					markObj(it.Table)
					markIdent(it.Alias)
				}
			}
		case *SeekConsumer:
			markObj(x.Consumer)
		case *TriggerSchedule:
			markObj(x.Name)
			for _, it := range x.Returning {
				if it != nil {
					markObj(it.Table)
					markIdent(it.Alias)
				}
			}
		case *PauseTarget:
			markObj(x.Name)
		case *ResumeTarget:
			markObj(x.Name)
		case *DropOutbox:
			markObj(x.TenantType)
			markObj(x.On)
		case *SetAutoIncrement:
			markObj(x.Table)
			markIdent(x.Column)
		case *CreateSchema:
			markIdent(x.Name)
		case *DropSchema:
			markIdent(x.Name)
		case *CreateTable:
			markObj(x.Name)
			markSchemaElements(x.SchemaElements)
			markIdent(x.TenantKey)
		case *AlterTable:
			markObj(x.Name)
			markSchemaAlteration(&x.SchemaAlteration)
		case *DropTable:
			markObj(x.Name)
		case *TruncateTable:
			markObj(x.Table)
		case *CreateType:
			markObj(x.Name)
		case *DropType:
			markObj(x.Name)
		case *CreateStream:
			markObj(x.Name)
			markSchemaElements(x.SchemaElements)
			markIdent(x.TenantKey)
			markSettings(x.Settings)
		case *AlterStream:
			markObj(x.Name)
			markSettings(x.Settings)
			markSchemaAlteration(x.Alter)
		case *DropStream:
			markObj(x.Name)
		case *TruncateStream:
			markObj(x.Stream)
		case *CreateQueue:
			markObj(x.Name)
			markSchemaElements(x.SchemaElements)
			markIdent(x.TenantKey)
			markSettings(x.Settings)
		case *AlterQueue:
			markObj(x.Name)
			markSettings(x.Settings)
			markSchemaAlteration(x.Alter)
		case *DropQueue:
			markObj(x.Name)
		case *TruncateQueue:
			markObj(x.Queue)
		case *CreateConsumer:
			markObj(x.Name)
			markObj(x.Stream)
			markSettings(x.Settings)
		case *AlterConsumer:
			markObj(x.Name)
			markSettings(x.Settings)
		case *DropConsumer:
			markObj(x.Name)
		case *CreateSchedule:
			markObj(x.Name)
			markSettings(x.Settings)
		case *AlterSchedule:
			markObj(x.Name)
			markSettings(x.Settings)
		case *DropSchedule:
			markObj(x.Name)
		case *CreateRole:
			markIdent(x.Name)
		case *DropRole:
			markIdent(x.Name)
		case *CreateToken:
			markIdent(x.Name)
		case *AlterToken:
			markIdent(x.Name)
		case *DropToken:
			markIdent(x.Name)
		case *CreateTokenIssuer:
			markIdent(x.Name)
		case *AlterTokenIssuer:
			markIdent(x.Name)
		case *DropTokenIssuer:
			markIdent(x.Name)
		}
		return WalkContinue
	})
	return info
}

func formatShapeRange(src string, tokens []token, start, end int, info shapeInfo, repl map[int]tokenReplacement, redactLiterals bool) string {
	typesMap := builtinTypeNames()
	var b strings.Builder
	var prev tokenKind
	prevCallLParen := false
	hasPrev := false
	for i := start; i <= end; i++ {
		if r, ok := repl[i]; ok && r.endIdx <= end {
			if r.text != "" {
				if hasPrev && needsShapeTokenSpace(prev, prevCallLParen, r.kind, r.text == "?") {
					b.WriteByte(' ')
				}
				b.WriteString(r.text)
				prev = r.kind
				prevCallLParen = false
				hasPrev = true
			}
			i = r.endIdx
			continue
		}
		t := tokens[i]
		var text string
		isRedacted := false
		callLParen := false
		switch {
		case redactLiterals && (isLiteralToken(t.kind) || info.literalOffsets[t.pos]):
			text = "?"
			isRedacted = true
		case t.kind == tIdent:
			upper := upperASCII(t.text)
			switch {
			case info.builtinCalls[t.pos]:
				text = upper
				callLParen = true
			case info.userIdents[t.pos]:
				text = t.text
			case typesMap[upper] || contextualKeywords[upper]:
				text = upper
			default:
				text = t.text
				callLParen = t.text == "dead_letters"
			}
		default:
			text = formatSingleToken(src, t)
			callLParen = t.kind == tKeyword && text == "CAST"
		}
		if hasPrev && needsShapeTokenSpace(prev, prevCallLParen, t.kind, isRedacted) {
			b.WriteByte(' ')
		}
		b.WriteString(text)
		prev = t.kind
		prevCallLParen = callLParen
		if isRedacted {
			prev = tInt
		}
		hasPrev = true
	}
	return b.String()
}

func needsShapeTokenSpace(prev tokenKind, prevCallLParen bool, cur tokenKind, curRedacted bool) bool {
	if cur == tLParen && prevCallLParen {
		return false
	}
	return needsTokenSpace(prev, cur, curRedacted)
}

// NormalizeAuditDDL returns a normalized SQL representation for audit logging.
// Auth and role statements are formatted from their typed ASTs, redacting any
// sha256 option value that is not exactly 64 lowercase hexadecimal bytes (and
// any unrecognized token option value) to '?'. Non-DDL statements and unparsed
// statements fall back to StatementShape so data values and secrets cannot leak.
func NormalizeAuditDDL(parsed *Parsed) NormalizedSQL {
	if parsed == nil || parsed.Statement == nil {
		return NormalizedSQL{}
	}
	switch s := parsed.Statement.(type) {
	case *Unparsed:
		return truncateNormalized(s.Kind().Name())
	case *CreateRole:
		return truncateNormalized(formatNamedRoleDDL("CREATE ROLE", "IF NOT EXISTS", s.IfNotExists, s.Name))
	case *DropRole:
		return truncateNormalized(formatNamedRoleDDL("DROP ROLE", "IF EXISTS", s.IfExists, s.Name))
	case *Grant:
		return truncateNormalized(formatGrantDDL("GRANT", "TO", s.Spec))
	case *Revoke:
		return truncateNormalized(formatGrantDDL("REVOKE", "FROM", s.Spec))
	case *CreateToken:
		return truncateNormalized(formatTokenDDL("CREATE TOKEN", "IF NOT EXISTS", s.IfNotExists, s.Name, "WITH", s.Settings))
	case *AlterToken:
		return truncateNormalized(formatTokenDDL("ALTER TOKEN", "", false, s.Name, "SET", s.Settings))
	case *DropToken:
		return truncateNormalized(formatNamedRoleDDL("DROP TOKEN", "IF EXISTS", s.IfExists, s.Name))
	case *CreateTokenIssuer:
		var b strings.Builder
		b.WriteString(formatNamedRoleDDL("CREATE TOKEN ISSUER", "IF NOT EXISTS", s.IfNotExists, s.Name))
		var f formatter
		f.quote(s.Issuer, '\'')
		b.WriteString(" FOR ")
		b.WriteString(f.b.String())
		writeTokenIssuerSettings(&b, "WITH", s.Settings)
		return truncateNormalized(b.String())
	case *AlterTokenIssuer:
		var b strings.Builder
		b.WriteString(formatNamedRoleDDL("ALTER TOKEN ISSUER", "", false, s.Name))
		writeTokenIssuerSettings(&b, "SET", s.Settings)
		return truncateNormalized(b.String())
	case *DropTokenIssuer:
		return truncateNormalized(formatNamedRoleDDL("DROP TOKEN ISSUER", "IF EXISTS", s.IfExists, s.Name))
	case *StartJob:
		if _, isAlter := s.Statement.(*AlterTable); isAlter {
			return formatAuditDDLTokens(parsed)
		}
		return StatementShape(parsed)
	case *CreateSchema, *DropSchema, *CreateType, *DropType,
		*CreateTable, *AlterTable, *DropTable,
		*CreateStream, *AlterStream, *DropStream,
		*CreateQueue, *AlterQueue, *DropQueue,
		*CreateConsumer, *AlterConsumer, *DropConsumer,
		*CreateSchedule, *AlterSchedule, *DropSchedule:
		return formatAuditDDLTokens(parsed)
	default:
		return StatementShape(parsed)
	}
}

func formatAuditDDLTokens(parsed *Parsed) NormalizedSQL {
	tokens, ok := lexTokens(parsed.Text)
	if !ok {
		return truncateNormalized(parsed.Statement.Kind().Name())
	}
	for len(tokens) > 0 && tokens[len(tokens)-1].kind == tSemicolon {
		tokens = tokens[:len(tokens)-1]
	}
	if len(tokens) == 0 {
		return NormalizedSQL{}
	}
	info := collectShapeInfo(parsed.Statement)
	return truncateNormalized(formatShapeRange(parsed.Text, tokens, 0, len(tokens)-1, info, nil, false))
}

func formatNamedRoleDDL(verb, cond string, hasCond bool, name *Ident) string {
	var b strings.Builder
	b.WriteString(verb)
	if hasCond && cond != "" {
		b.WriteByte(' ')
		b.WriteString(cond)
	}
	if name != nil {
		b.WriteByte(' ')
		b.WriteString(FormatIdent(name))
	}
	return b.String()
}

func formatGrantDDL(verb, dir string, spec GrantSpec) string {
	var b strings.Builder
	b.WriteString(verb)
	b.WriteByte(' ')
	switch sp := spec.(type) {
	case *RoleGrantSpec:
		if sp.Member != nil {
			b.WriteString(FormatIdent(sp.Member))
		}
		b.WriteByte(' ')
		b.WriteString(dir)
		if sp.Role != nil {
			b.WriteByte(' ')
			b.WriteString(FormatIdent(sp.Role))
		}
	case *PrivilegeGrantSpec:
		b.WriteString(strings.Join(sp.Privileges, ", "))
		switch tgt := sp.Target.(type) {
		case InstanceGrantTarget:
		case SchemaGrantTarget:
			b.WriteString(" ON SCHEMA ")
			if tgt.Name != nil {
				b.WriteString(FormatIdent(tgt.Name))
			}
		case TenantTypeGrantTarget:
			b.WriteString(" ON TENANT TYPE ")
			if tgt.Name != nil {
				b.WriteString(FormatObjectName(tgt.Name))
			}
		case TableGrantTarget:
			b.WriteString(" ON TABLE ")
			if tgt.Name != nil {
				b.WriteString(FormatObjectName(tgt.Name))
			}
		case StreamGrantTarget:
			b.WriteString(" ON STREAM ")
			if tgt.Name != nil {
				b.WriteString(FormatObjectName(tgt.Name))
			}
		case QueueGrantTarget:
			b.WriteString(" ON QUEUE ")
			if tgt.Name != nil {
				b.WriteString(FormatObjectName(tgt.Name))
			}
		case ConsumerGrantTarget:
			b.WriteString(" ON CONSUMER ")
			if tgt.Name != nil {
				b.WriteString(FormatObjectName(tgt.Name))
			}
		case ScheduleGrantTarget:
			b.WriteString(" ON SCHEDULE ")
			if tgt.Name != nil {
				b.WriteString(FormatObjectName(tgt.Name))
			}
		}
		b.WriteByte(' ')
		b.WriteString(dir)
		if sp.Role != nil {
			b.WriteByte(' ')
			b.WriteString(FormatIdent(sp.Role))
		}
	}
	return b.String()
}

func formatTokenDDL(verb, cond string, hasCond bool, name *Ident, clause string, settings []*Setting) string {
	var b strings.Builder
	b.WriteString(formatNamedRoleDDL(verb, cond, hasCond, name))
	if len(settings) == 0 {
		return b.String()
	}
	b.WriteByte(' ')
	b.WriteString(clause)
	b.WriteString(" (")
	for i, s := range settings {
		if i > 0 {
			b.WriteString(", ")
		}
		if s == nil || s.Name == nil {
			continue
		}
		key := s.Name.Name
		b.WriteString(FormatIdent(s.Name))
		b.WriteString(" = ")
		switch {
		case strings.EqualFold(key, "sha256"):
			if lit, ok := s.Value.(*Literal); ok && lit.Kind == LiteralString && isValidSHA256Hex(lit.Text.Raw()) {
				b.WriteByte('\'')
				b.WriteString(lit.Text.Raw())
				b.WriteByte('\'')
			} else {
				b.WriteString("'?'")
			}
		case strings.EqualFold(key, "role"), strings.EqualFold(key, "expires_at"):
			if s.Value != nil {
				b.WriteString(FormatExpr(s.Value))
			} else {
				b.WriteString("'?'")
			}
		default:
			b.WriteString("'?'")
		}
	}
	b.WriteByte(')')
	return b.String()
}

func writeTokenIssuerSettings(b *strings.Builder, clause string, settings []*Setting) {
	if len(settings) == 0 {
		return
	}
	b.WriteByte(' ')
	b.WriteString(clause)
	b.WriteString(" (")
	for i, s := range settings {
		if i > 0 {
			b.WriteString(", ")
		}
		if s == nil || s.Name == nil {
			continue
		}
		b.WriteString(FormatIdent(s.Name))
		b.WriteString(" = ")
		switch strings.ToLower(s.Name.Name) {
		case "jwks_url", "audience", "roles", "subject", "role_claim", "tenant_type", "tenant_claim":
			if s.Value != nil {
				b.WriteString(FormatExpr(s.Value))
			} else {
				b.WriteString("'?'")
			}
		default:
			b.WriteString("'?'")
		}
	}
	b.WriteByte(')')
}

func isValidSHA256Hex(s string) bool {
	if len(s) != sha256.Size*2 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if ('0' <= c && c <= '9') || ('a' <= c && c <= 'f') {
			continue
		}
		return false
	}
	return true
}

func lexTokens(src string) (tokens []token, ok bool) {
	if err := confine(func() {
		l := lexer{src: src}
		for {
			t := l.next()
			if t.kind == tEOF {
				return
			}
			tokens = append(tokens, t)
		}
	}); err != nil {
		return nil, false
	}
	return tokens, true
}

func isLiteralToken(k tokenKind) bool {
	switch k {
	case tInt, tDecimal, tFloat, tString, tBytes:
		return true
	case tEOF, tIdent, tQuotedIdent, tKeyword, tParam,
		tComma, tSemicolon, tDot, tLParen, tRParen, tLBracket, tRBracket,
		tPlus, tMinus, tStar, tSlash, tPercent, tEq, tNe, tLt, tLe, tGt, tGe,
		tConcat, tArrow, tArrowText, tFatArrow:
		return false
	}
	return false
}

func formatSingleToken(src string, t token) string {
	var f formatter
	switch t.kind {
	case tKeyword:
		return upperASCII(t.text)
	case tQuotedIdent:
		f.quote(t.text, '"')
		return f.b.String()
	case tString:
		f.quote(t.text, '\'')
		return f.b.String()
	case tBytes:
		f.b.WriteByte('X')
		f.quote(t.text, '\'')
		return f.b.String()
	case tParam:
		return "$" + t.text
	case tEOF, tIdent, tInt, tDecimal, tFloat:
		return t.text
	case tComma, tSemicolon, tDot, tLParen, tRParen, tLBracket, tRBracket,
		tPlus, tMinus, tStar, tSlash, tPercent, tEq, tNe, tLt, tLe, tGt, tGe,
		tConcat, tArrow, tArrowText, tFatArrow:
		if 0 <= t.pos && t.pos <= t.end && t.end <= len(src) {
			return src[t.pos:t.end]
		}
		return t.text
	}
	return t.text
}

func needsTokenSpace(prev, cur tokenKind, curRedacted bool) bool {
	switch cur {
	case tComma, tRParen, tRBracket, tSemicolon, tDot, tLBracket, tArrow, tArrowText:
		return false
	case tEOF, tIdent, tQuotedIdent, tKeyword, tInt, tDecimal, tFloat, tString, tBytes, tParam,
		tLParen, tPlus, tMinus, tStar, tSlash, tPercent, tEq, tNe, tLt, tLe, tGt, tGe, tConcat, tFatArrow:
	}
	switch prev {
	case tLParen, tLBracket, tDot, tArrow, tArrowText:
		return false
	case tEOF, tIdent, tQuotedIdent, tKeyword, tInt, tDecimal, tFloat, tString, tBytes, tParam,
		tComma, tSemicolon, tRParen, tRBracket, tPlus, tMinus, tStar, tSlash, tPercent,
		tEq, tNe, tLt, tLe, tGt, tGe, tConcat, tFatArrow:
	}
	if prev == tMinus && curRedacted {
		return false
	}
	return true
}

func truncateNormalized(s string) NormalizedSQL {
	out, _ := truncateNormalizedWithFlag(s)
	return out
}

func truncateNormalizedWithFlag(s string) (NormalizedSQL, bool) {
	if len(s) <= MaxNormalizedSQLBytes && utf8.ValidString(s) {
		return NormalizedSQL{s: s}, false
	}
	var b strings.Builder
	b.Grow(min(len(s), MaxNormalizedSQLBytes))
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			i++
			continue
		}
		if b.Len()+size > MaxNormalizedSQLBytes {
			break
		}
		b.WriteString(s[i : i+size])
		i += size
	}
	return NormalizedSQL{s: b.String()}, b.Len() < len(s)
}
