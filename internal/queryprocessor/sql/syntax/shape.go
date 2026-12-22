package syntax

import (
	"crypto/sha256"
	"strings"
	"unicode/utf8"
)

// MaxNormalizedSQLBytes is the maximum byte length of a NormalizedSQL string.
const MaxNormalizedSQLBytes = 4096

// NormalizedSQL holds a secret-redacted, normalized SQL representation
// truncated on a UTF-8 rune boundary to at most MaxNormalizedSQLBytes bytes.
// It implements dberr.Named; its unexported field is constructed only by
// NormalizeAuditDDL and StatementShape.
type NormalizedSQL struct {
	s string
}

// IdentName returns the normalized SQL text for errors and audit logs.
func (n NormalizedSQL) IdentName() string { return n.s }

// String returns the normalized SQL text.
func (n NormalizedSQL) String() string { return n.s }

// StatementShape returns a secret-safe normalized shape for parsed, replacing
// every literal value with '?' (using Walk to locate AST literals and the
// lexer to drop comments and replace all literal tokens) and truncating on a
// UTF-8 rune boundary to at most MaxNormalizedSQLBytes bytes. Unparsed
// statements emit only their fixed statement kind name.
func StatementShape(parsed *Parsed) NormalizedSQL {
	if parsed == nil || parsed.Statement == nil {
		return NormalizedSQL{}
	}
	if _, unparsed := parsed.Statement.(*Unparsed); unparsed {
		return truncateNormalized(parsed.Statement.Kind().Name())
	}
	literalOffsets := map[int]bool{}
	Walk(parsed.Statement, func(n Node) WalkAction {
		if x, ok := n.(*Literal); ok {
			literalOffsets[x.Pos()] = true
		}
		return WalkContinue
	})
	tokens, ok := lexTokens(parsed.Text)
	if !ok {
		return truncateNormalized(parsed.Statement.Kind().Name())
	}
	return truncateNormalized(formatTokenStream(parsed.Text, tokens, true, literalOffsets))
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
	case *StartJob:
		if _, isAlter := s.Statement.(*AlterTable); isAlter {
			tokens, ok := lexTokens(parsed.Text)
			if !ok {
				return truncateNormalized(s.Kind().Name())
			}
			return truncateNormalized(formatTokenStream(parsed.Text, tokens, false, nil))
		}
		return StatementShape(parsed)
	case *CreateSchema, *DropSchema, *CreateType, *DropType,
		*CreateTable, *AlterTable, *DropTable,
		*CreateStream, *AlterStream, *DropStream,
		*CreateQueue, *AlterQueue, *DropQueue,
		*CreateConsumer, *AlterConsumer, *DropConsumer,
		*CreateSchedule, *AlterSchedule, *DropSchedule:
		tokens, ok := lexTokens(parsed.Text)
		if !ok {
			return truncateNormalized(s.Kind().Name())
		}
		return truncateNormalized(formatTokenStream(parsed.Text, tokens, false, nil))
	default:
		return StatementShape(parsed)
	}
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

func formatTokenStream(src string, tokens []token, redactLiterals bool, literalOffsets map[int]bool) string {
	for len(tokens) > 0 && tokens[len(tokens)-1].kind == tSemicolon {
		tokens = tokens[:len(tokens)-1]
	}
	var b strings.Builder
	var prev tokenKind
	hasPrev := false
	for _, t := range tokens {
		var text string
		isRedacted := false
		if redactLiterals && (isLiteralToken(t.kind) || literalOffsets[t.pos]) {
			text = "?"
			isRedacted = true
		} else {
			text = formatSingleToken(src, t)
		}
		if hasPrev && needsTokenSpace(prev, t.kind, isRedacted) {
			b.WriteByte(' ')
		}
		b.WriteString(text)
		prev = t.kind
		if isRedacted {
			prev = tInt
		}
		hasPrev = true
	}
	return b.String()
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
	if len(s) <= MaxNormalizedSQLBytes && utf8.ValidString(s) {
		return NormalizedSQL{s: s}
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
	return NormalizedSQL{s: b.String()}
}
