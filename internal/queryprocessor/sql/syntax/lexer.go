package syntax

import (
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// lexer splits a statement into tokens. It reads one token at a time, so
// that the memory of a long statement does not hold all its tokens at once.
type lexer struct {
	src string
	off int
}

// next returns the next token, with the offset after its last byte. At the
// end of the statement it returns a token of the kind tEOF, again on every
// call. It stops the parse with a syntax error at text that begins no
// token.
func (l *lexer) next() token {
	t := l.scan()
	t.end = l.off
	return t
}

// scan returns the next token, as next does, without its end.
func (l *lexer) scan() token {
	l.skipSpace()
	start := l.off
	if l.off >= len(l.src) {
		return token{kind: tEOF, pos: start}
	}
	c := l.src[l.off]
	switch {
	case c == '\'':
		return token{kind: tString, pos: start, text: l.quoted(start, '\'', "a string literal has no closing quote")}
	case c == '"':
		name := l.quoted(start, '"', "a quoted name has no closing quote")
		if name == "" {
			fail(start, "a quoted name is empty")
		}
		return token{kind: tQuotedIdent, pos: start, text: name}
	case c == '$':
		return l.namedParam()
	case (c == 'x' || c == 'X') && l.off+1 < len(l.src) && l.src[l.off+1] == '\'':
		l.off++
		return token{kind: tBytes, pos: start, text: l.quoted(start, '\'', "a bytes literal has no closing quote")}
	case isDigit(c) || c == '.' && l.off+1 < len(l.src) && isDigit(l.src[l.off+1]):
		return l.number()
	case c < utf8.RuneSelf && (isLetter(c) || c == '_'):
		return l.ident()
	case c >= utf8.RuneSelf:
		if r, _ := utf8.DecodeRuneInString(l.src[l.off:]); unicode.IsLetter(r) {
			return l.ident()
		}
		fail(start, "a character that begins no token")
	}
	return l.operator()
}

// skipSpace skips white space and comments. A comment is "--" up to the end
// of the line, or "/*" up to the "*/" that closes it. A comment of the second
// form can hold another one.
func (l *lexer) skipSpace() {
	for l.off < len(l.src) {
		switch c := l.src[l.off]; {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v':
			l.off++
		case strings.HasPrefix(l.src[l.off:], "--"):
			end := strings.IndexByte(l.src[l.off:], '\n')
			if end < 0 {
				l.off = len(l.src)
			} else {
				l.off += end + 1
			}
		case strings.HasPrefix(l.src[l.off:], "/*"):
			l.blockComment()
		default:
			return
		}
	}
}

// blockComment skips a comment that begins with "/*".
func (l *lexer) blockComment() {
	start := l.off
	depth := 0
	for l.off < len(l.src) {
		switch {
		case strings.HasPrefix(l.src[l.off:], "/*"):
			depth++
			l.off += 2
		case strings.HasPrefix(l.src[l.off:], "*/"):
			depth--
			l.off += 2
			if depth == 0 {
				return
			}
		default:
			l.off++
		}
	}
	fail(start, "a comment has no closing */")
}

// quoted reads text in the quote q, where two quotes stand for one. It
// returns the text without the quotes. The token begins at the offset
// start, and msg is the message of the error at start when the text has no
// closing quote.
func (l *lexer) quoted(start int, q byte, msg dberr.ConstMsg) string {
	l.off++
	from := l.off
	var b strings.Builder
	for {
		i := strings.IndexByte(l.src[l.off:], q)
		if i < 0 {
			fail(start, msg)
		}
		l.off += i + 1
		if l.off < len(l.src) && l.src[l.off] == q {
			// Two quotes stand for one quote.
			b.WriteString(l.src[from:l.off])
			l.off++
			from = l.off
			continue
		}
		if b.Len() == 0 {
			return l.src[from : l.off-1]
		}
		b.WriteString(l.src[from : l.off-1])
		return b.String()
	}
}

// number reads a numeric literal (digits with an optional fraction and an
// optional exponent) or, when a digit-leading integer or decimal mantissa with
// no exponent is immediately followed by an ASCII letter, a size literal or an
// interval literal. Any other letter, digit, '_', '.', or non-ASCII byte
// right after the literal is a syntax error, so that "1abc" is not read as
// "1" and a name.
func (l *lexer) number() token {
	start := l.off
	kind := tInt
	l.digits()
	fracEmpty := false
	if l.off < len(l.src) && l.src[l.off] == '.' {
		kind = tDecimal
		l.off++
		fracStart := l.off
		l.digits()
		fracEmpty = l.off == fracStart
	}
	hasExp := false
	if l.off < len(l.src) && (l.src[l.off] == 'e' || l.src[l.off] == 'E') {
		hasExp = true
		kind = tFloat
		l.off++
		if l.off < len(l.src) && (l.src[l.off] == '+' || l.src[l.off] == '-') {
			l.off++
		}
		if l.off >= len(l.src) || !isDigit(l.src[l.off]) {
			fail(start, "the exponent of a number has no digits")
		}
		l.digits()
	}
	if !hasExp && !fracEmpty && isDigit(l.src[start]) && l.off < len(l.src) && isLetter(l.src[l.off]) {
		if tok, ok := l.scanUnitLiteral(start); ok {
			return tok
		}
	}
	if l.off < len(l.src) && isNumberTrailer(l.src[l.off]) {
		fail(l.off, "a number is followed by a letter, a digit, or '.'")
	}
	return token{kind: kind, pos: start, text: l.src[start:l.off]}
}

func (l *lexer) scanUnitLiteral(start int) (token, bool) {
	unitEnd := l.off
	for unitEnd < len(l.src) && isLetter(l.src[unitEnd]) {
		unitEnd++
	}
	if _, isSize := sizeUnitShifts[l.src[l.off:unitEnd]]; isSize && (unitEnd >= len(l.src) || !isNumberTrailer(l.src[unitEnd])) {
		l.off = unitEnd
		return token{kind: tSize, pos: start, text: l.src[start:unitEnd]}, true
	}
	if n, ok := timeval.ScanUnitInterval(l.src[start:]); ok {
		end := start + n
		if end >= len(l.src) || !isNumberTrailer(l.src[end]) {
			l.off = end
			return token{kind: tInterval, pos: start, text: l.src[start:end]}, true
		}
	}
	return token{}, false
}

var sizeUnitShifts = map[string]uint{
	"B":   0,
	"KiB": 10,
	"MiB": 20,
	"GiB": 30,
	"TiB": 40,
}

// SplitSizeLiteral splits a size literal such as "1.5GiB" into its integer
// digits, optional fractional digits, and binary bit shift (0 for B, 10 for
// KiB, 20 for MiB, 30 for GiB, 40 for TiB). It returns ok=false when raw is
// not decimal digits with an optional fraction followed directly by a known
// size unit.
func SplitSizeLiteral(raw string) (whole, frac string, shift uint, ok bool) {
	i := len(raw)
	for i > 0 && isLetter(raw[i-1]) {
		i--
	}
	mant, unit := raw[:i], raw[i:]
	shift, ok = sizeUnitShifts[unit]
	if !ok || mant == "" {
		return "", "", 0, false
	}
	whole, frac, hasDot := strings.Cut(mant, ".")
	if whole == "" || hasDot && frac == "" || !allDigits(whole) || !allDigits(frac) {
		return "", "", 0, false
	}
	return whole, frac, shift, true
}

func allDigits(s string) bool {
	for i := range len(s) {
		if !isDigit(s[i]) {
			return false
		}
	}
	return true
}

func isNumberTrailer(c byte) bool {
	return isDigit(c) || isLetter(c) || c == '_' || c == '.' || c >= utf8.RuneSelf
}

func (l *lexer) digits() {
	for l.off < len(l.src) && isDigit(l.src[l.off]) {
		l.off++
	}
}

// ident reads an unquoted identifier or a reserved word. An identifier has
// letters, digits, and '_', and does not begin with a digit.
func (l *lexer) ident() token {
	start := l.off
	for l.off < len(l.src) {
		c := l.src[l.off]
		if c < utf8.RuneSelf {
			if !isLetter(c) && !isDigit(c) && c != '_' {
				break
			}
			l.off++
			continue
		}
		r, size := utf8.DecodeRuneInString(l.src[l.off:])
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			break
		}
		l.off += size
	}
	text := l.src[start:l.off]
	if w, ok := reservedWord(text); ok {
		return token{kind: tKeyword, pos: start, text: w}
	}
	return token{kind: tIdent, pos: start, text: text}
}

// namedParam reads a named parameter '$<name>'.
func (l *lexer) namedParam() token {
	start := l.off
	l.off++
	if l.off >= len(l.src) {
		fail(start, "a parameter has no name after '$'")
	}
	c := l.src[l.off]
	if c < utf8.RuneSelf {
		if !isLetter(c) && c != '_' {
			fail(start, "a parameter has no name after '$'")
		}
	} else {
		r, _ := utf8.DecodeRuneInString(l.src[l.off:])
		if !unicode.IsLetter(r) {
			fail(start, "a parameter has no name after '$'")
		}
	}
	for l.off < len(l.src) {
		c := l.src[l.off]
		if c < utf8.RuneSelf {
			if !isLetter(c) && !isDigit(c) && c != '_' {
				break
			}
			l.off++
			continue
		}
		r, size := utf8.DecodeRuneInString(l.src[l.off:])
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			break
		}
		l.off += size
	}
	return token{kind: tParam, pos: start, text: l.src[start+1 : l.off]}
}

// operator reads a punctuation mark or an operator.
func (l *lexer) operator() token {
	start := l.off
	rest := l.src[l.off:]
	kind, size := tEOF, 1
	switch rest[0] {
	case ',':
		kind = tComma
	case ';':
		kind = tSemicolon
	case '.':
		kind = tDot
	case '(':
		kind = tLParen
	case ')':
		kind = tRParen
	case '[':
		kind = tLBracket
	case ']':
		kind = tRBracket
	case '+':
		kind = tPlus
	case '-':
		switch {
		case strings.HasPrefix(rest, "->>"):
			kind, size = tArrowText, 3
		case strings.HasPrefix(rest, "->"):
			kind, size = tArrow, 2
		default:
			kind = tMinus
		}
	case '*':
		kind = tStar
	case '/':
		kind = tSlash
	case '%':
		kind = tPercent
	case '=':
		if strings.HasPrefix(rest, "=>") {
			kind, size = tFatArrow, 2
		} else {
			kind = tEq
		}
	case '!':
		if strings.HasPrefix(rest, "!=") {
			kind, size = tNe, 2
		}
	case '<':
		switch {
		case strings.HasPrefix(rest, "<="):
			kind, size = tLe, 2
		case strings.HasPrefix(rest, "<>"):
			kind, size = tNe, 2
		default:
			kind = tLt
		}
	case '>':
		if strings.HasPrefix(rest, ">=") {
			kind, size = tGe, 2
		} else {
			kind = tGt
		}
	case '|':
		if strings.HasPrefix(rest, "||") {
			kind, size = tConcat, 2
		}
	case '?':
		fail(start, "a parameter has a name: write $<name>, not ?")
	}
	if kind == tEOF {
		fail(start, "a character that begins no token")
	}
	l.off += size
	return token{kind: kind, pos: start}
}

func isDigit(c byte) bool  { return '0' <= c && c <= '9' }
func isLetter(c byte) bool { return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' }

// ScanParamNames returns the names of the parameters '$<name>' of text, each
// once, in the order of their first occurrences. It reads the tokens of text
// and does not parse it, so it also reads a text that does not parse. At text
// that begins no token, such as a string literal that does not close, it
// stops, and returns the names before it.
func ScanParamNames(text string) []string {
	l := lexer{src: text}
	var names []string
	seen := map[string]bool{}
	skipped(func() {
		for t := l.next(); t.kind != tEOF; t = l.next() {
			if t.kind == tParam && !seen[t.text] {
				seen[t.text] = true
				names = append(names, t.text)
			}
		}
	})
	return names
}
