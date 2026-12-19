package syntax

import "github.com/osmiadb/osmia/internal/dberr"

// tokenKind is the kind of a token.
type tokenKind uint8

const (
	tEOF tokenKind = iota
	tIdent
	tQuotedIdent
	tKeyword
	tInt
	tDecimal
	tFloat
	tString
	tBytes
	tParam
	tComma
	tSemicolon
	tDot
	tLParen
	tRParen
	tLBracket
	tRBracket
	tPlus
	tMinus
	tStar
	tSlash
	tPercent
	tEq
	tNe
	tLt
	tLe
	tGt
	tGe
	tConcat
	tArrow
	tArrowText
	tFatArrow
)

// kindNames are the names of the kinds of the tokens. An error names the
// kind of a token and never its text, because the text can be a data value.
var kindNames = [...]string{
	tEOF:         "the end of the statement",
	tIdent:       "a name",
	tQuotedIdent: "a quoted name",
	tKeyword:     "a reserved word",
	tInt:         "an integer literal",
	tDecimal:     "a decimal literal",
	tFloat:       "a float literal",
	tString:      "a string literal",
	tBytes:       "a bytes literal",
	tParam:       "a parameter",
	tComma:       "','",
	tSemicolon:   "';'",
	tDot:         "'.'",
	tLParen:      "'('",
	tRParen:      "')'",
	tLBracket:    "'['",
	tRBracket:    "']'",
	tPlus:        "'+'",
	tMinus:       "'-'",
	tStar:        "'*'",
	tSlash:       "'/'",
	tPercent:     "'%'",
	tEq:          "'='",
	tNe:          "'!='",
	tLt:          "'<'",
	tLe:          "'<='",
	tGt:          "'>'",
	tGe:          "'>='",
	tConcat:      "'||'",
	tArrow:       "'->'",
	tArrowText:   "'->>'",
	tFatArrow:    "'=>'",
}

func (k tokenKind) String() string { return kindNames[k] }

func (k tokenKind) msg() dberr.Msg {
	switch k {
	case tEOF:
		return dberr.Sprintf("the end of the statement")
	case tIdent:
		return dberr.Sprintf("a name")
	case tQuotedIdent:
		return dberr.Sprintf("a quoted name")
	case tKeyword:
		return dberr.Sprintf("a reserved word")
	case tInt:
		return dberr.Sprintf("an integer literal")
	case tDecimal:
		return dberr.Sprintf("a decimal literal")
	case tFloat:
		return dberr.Sprintf("a float literal")
	case tString:
		return dberr.Sprintf("a string literal")
	case tBytes:
		return dberr.Sprintf("a bytes literal")
	case tParam:
		return dberr.Sprintf("a parameter")
	case tComma:
		return dberr.Sprintf("','")
	case tSemicolon:
		return dberr.Sprintf("';'")
	case tDot:
		return dberr.Sprintf("'.'")
	case tLParen:
		return dberr.Sprintf("'('")
	case tRParen:
		return dberr.Sprintf("')'")
	case tLBracket:
		return dberr.Sprintf("'['")
	case tRBracket:
		return dberr.Sprintf("']'")
	case tPlus:
		return dberr.Sprintf("'+'")
	case tMinus:
		return dberr.Sprintf("'-'")
	case tStar:
		return dberr.Sprintf("'*'")
	case tSlash:
		return dberr.Sprintf("'/'")
	case tPercent:
		return dberr.Sprintf("'%'")
	case tEq:
		return dberr.Sprintf("'='")
	case tNe:
		return dberr.Sprintf("'!='")
	case tLt:
		return dberr.Sprintf("'<'")
	case tLe:
		return dberr.Sprintf("'<='")
	case tGt:
		return dberr.Sprintf("'>'")
	case tGe:
		return dberr.Sprintf("'>='")
	case tConcat:
		return dberr.Sprintf("'||'")
	case tArrow:
		return dberr.Sprintf("'->'")
	case tArrowText:
		return dberr.Sprintf("'->>'")
	case tFatArrow:
		return dberr.Sprintf("'=>'")
	}
	return dberr.Sprintf("a token")
}

// token is one token of a statement.
type token struct {
	kind tokenKind
	// pos is the byte offset of the first byte of the token in the
	// statement, and end the offset after its last byte.
	pos, end int
	// text is the name of an identifier without its quotes, the value of a
	// string literal without its quotes and escapes, the digits of a bytes
	// literal, or the text of a number. A reserved word has its text in
	// upper case.
	text string
}
