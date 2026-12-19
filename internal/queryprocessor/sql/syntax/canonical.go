package syntax

import (
	"encoding/binary"
	"slices"
)

// canonical returns the canonical token stream of the query of s, a SELECT
// or an EXPLAIN of a SELECT, from the tokens that the parser consumed and
// the identifiers that it folded, or nil for another statement. The
// pagination of the query takes the stream into its fingerprint.
//
// The stream starts at the query, so a leading EXPLAIN is out of it. It has
// no comment, no whitespace, and no trailing ';'. It has each reserved word,
// each contextual keyword (BY, NULLS, FIRST, LAST, BETWEEN, ESCAPE, EXISTS,
// STRUCT), each built-in function name, each built-in type name, and the
// hex digits of each bytes literal in upper case. It keeps the case and
// the quoting of each identifier, and the exact type and spelling of each
// numeric and string literal. Each token is its kind, the length of its
// text as a uvarint, and its text.
func (p *parser) canonical(s Statement) []byte {
	if ex, ok := s.(*Explain); ok {
		s = ex.Statement
	}
	q, ok := s.(*Query)
	if !ok {
		return nil
	}
	slices.Sort(p.folds)
	var out []byte
	for _, t := range p.consumed {
		if t.pos < q.Pos() {
			continue
		}
		if t.kind == tSemicolon {
			break
		}
		text := t.text
		switch t.kind {
		case tIdent:
			if _, folded := slices.BinarySearch(p.folds, t.pos); folded {
				text = upperASCII(text)
			}
		case tBytes:
			text = upperASCII(text)
		case tEOF, tQuotedIdent, tKeyword, tInt, tDecimal, tFloat, tString, tParam,
			tComma, tSemicolon, tDot, tLParen, tRParen, tLBracket, tRBracket,
			tPlus, tMinus, tStar, tSlash, tPercent, tEq, tNe, tLt, tLe, tGt, tGe,
			tConcat, tArrow, tArrowText, tFatArrow:
		}
		out = append(out, byte(t.kind))
		out = binary.AppendUvarint(out, uint64(len(text)))
		out = append(out, text...)
	}
	return out
}
