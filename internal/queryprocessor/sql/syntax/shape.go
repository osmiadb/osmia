package syntax

import (
	"cmp"
	"crypto/sha256"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/format/ids"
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

type shapeInfo struct {
	roles              []identRole
	literalOffsets     map[int]bool
	typedLiteralStarts map[int]bool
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
//   - Keywords (including contextual keywords), function and table-function
//     names (including DEAD_LETTERS), and builtin type names are uppercased;
//     user-defined names keep their original case.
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
	info := collectShapeInfo(parsed)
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

func collectShapeInfo(parsed *Parsed) shapeInfo {
	info := shapeInfo{
		roles:              parsed.roles,
		literalOffsets:     map[int]bool{},
		typedLiteralStarts: map[int]bool{},
	}
	Walk(parsed.Statement, func(n Node) WalkAction {
		switch x := n.(type) {
		case *Literal:
			if x.Kind != LiteralBool && x.Kind != LiteralNull {
				info.literalOffsets[x.Pos()] = true
			}
		case *TypedLiteral:
			info.typedLiteralStarts[x.Pos()] = true
		}
		return WalkContinue
	})
	return info
}

func formatShapeRange(src string, tokens []token, start, end int, info shapeInfo, repl map[int]tokenReplacement, redactLiterals bool) string {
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
			switch roleAt(info.roles, t.pos) {
			case roleName:
				text = t.text
			case roleCall:
				text = upperASCII(t.text)
				callLParen = true
			case roleKeywordOrType:
				text = upperASCII(t.text)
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
		return truncateNormalized(formatTokenDDL(parsed, "CREATE TOKEN", "IF NOT EXISTS", s.IfNotExists, s.Name, s.SettingsForm, true, s.Settings))
	case *AlterToken:
		return truncateNormalized(formatTokenDDL(parsed, "ALTER TOKEN", "", false, s.Name, s.SettingsForm, false, s.Settings))
	case *DropToken:
		return truncateNormalized(formatNamedRoleDDL("DROP TOKEN", "IF EXISTS", s.IfExists, s.Name))
	case *CreateTokenIssuer:
		var b strings.Builder
		b.WriteString(formatNamedRoleDDL("CREATE TOKEN ISSUER", "IF NOT EXISTS", s.IfNotExists, s.Name))
		var f formatter
		f.quote(s.Issuer, '\'')
		b.WriteString(" FOR ")
		b.WriteString(f.b.String())
		writeTokenIssuerSettings(parsed, &b, s.SettingsForm, true, s.Settings)
		return truncateNormalized(b.String())
	case *AlterTokenIssuer:
		var b strings.Builder
		b.WriteString(formatNamedRoleDDL("ALTER TOKEN ISSUER", "", false, s.Name))
		writeTokenIssuerSettings(parsed, &b, s.SettingsForm, false, s.Settings)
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
	info := shapeInfo{roles: parsed.roles}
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

func writeSettingsOpen(b *strings.Builder, form SettingsForm, create bool) {
	if form == SettingsClauseSet {
		b.WriteString(" SET ")
		return
	}
	if create {
		b.WriteString(" WITH (")
		return
	}
	b.WriteString(" SET (")
}

func writeSettingsClose(b *strings.Builder, form SettingsForm) {
	if form != SettingsClauseSet {
		b.WriteByte(')')
	}
}

func formatTokenDDL(parsed *Parsed, verb, cond string, hasCond bool, name *Ident, form SettingsForm, create bool, settings []*Setting) string {
	var b strings.Builder
	b.WriteString(formatNamedRoleDDL(verb, cond, hasCond, name))
	if len(settings) == 0 {
		return b.String()
	}
	formatAllowed := allowedSettingFormatter(parsed)
	writeSettingsOpen(&b, form, create)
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
			b.WriteString(formatAllowed(s))
		default:
			b.WriteString("'?'")
		}
	}
	writeSettingsClose(&b, form)
	return b.String()
}

func writeTokenIssuerSettings(parsed *Parsed, b *strings.Builder, form SettingsForm, create bool, settings []*Setting) {
	if len(settings) == 0 {
		return
	}
	formatAllowed := allowedSettingFormatter(parsed)
	writeSettingsOpen(b, form, create)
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
			b.WriteString(formatAllowed(s))
		default:
			b.WriteString("'?'")
		}
	}
	writeSettingsClose(b, form)
}

// allowedSettingFormatter returns the function that writes the value of a
// setting of parsed whose text may be shown. The function writes the tokens of
// the value from the statement text. It writes '?' when the statement has no
// value, the text does not lex, or the span does not start and end on token
// boundaries.
func allowedSettingFormatter(parsed *Parsed) func(*Setting) string {
	const redacted = "'?'"
	tokens, ok := lexTokens(parsed.Text)
	if !ok {
		return func(*Setting) string { return redacted }
	}
	info := shapeInfo{roles: parsed.roles}
	return func(s *Setting) string {
		if s.Value == nil {
			return redacted
		}
		first, last, ok := tokenSpan(tokens, s.valueStart, s.valueEnd)
		if !ok {
			return redacted
		}
		return formatShapeRange(parsed.Text, tokens, first, last, info, nil, false)
	}
}

// tokenSpan returns the indexes of the first and the last token of the bytes
// from start to end. ok is false unless a token starts at start and a token at
// or after it ends at end.
func tokenSpan(tokens []token, start, end int) (first, last int, ok bool) {
	i, found := slices.BinarySearchFunc(tokens, start, func(t token, target int) int {
		return cmp.Compare(t.pos, target)
	})
	if !found {
		return 0, 0, false
	}
	j := i
	for j < len(tokens) && tokens[j].end <= end {
		j++
	}
	if j == i || tokens[j-1].end != end {
		return 0, 0, false
	}
	return i, j - 1, true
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
	case tInt, tDecimal, tFloat, tInterval, tSize, tString, tBytes:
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
	case tEOF, tIdent, tInt, tDecimal, tFloat, tInterval, tSize:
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
	case tEOF, tIdent, tQuotedIdent, tKeyword, tInt, tDecimal, tFloat, tInterval, tSize, tString, tBytes, tParam,
		tLParen, tPlus, tMinus, tStar, tSlash, tPercent, tEq, tNe, tLt, tLe, tGt, tGe, tConcat, tFatArrow:
	}
	switch prev {
	case tLParen, tLBracket, tDot, tArrow, tArrowText:
		return false
	case tEOF, tIdent, tQuotedIdent, tKeyword, tInt, tDecimal, tFloat, tInterval, tSize, tString, tBytes, tParam,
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
