package syntax

import (
	"encoding/binary"
	"io"
)

// WriteCanonicalQuery writes a canonical token stream of the parsed query q
// (from its original text sql) to w, suitable for query fingerprinting.
//
// It starts at q.Pos() (so any leading EXPLAIN is excluded), skips comments,
// whitespace, and any trailing ';', uppercases reserved words, contextual
// keywords (BY, NULLS, FIRST, LAST, BETWEEN, ESCAPE, EXISTS, STRUCT), built-in
// function names, built-in type names, and hex bytes literal digits, and
// preserves identifier case/quoting and exact numeric/string literal types and
// spellings.
func WriteCanonicalQuery(w io.Writer, sql string, q *Query) {
	p := &parser{lex: lexer{src: sql, off: q.Pos()}, folded: map[int]struct{}{}}
	if q.CrossTenant {
		p.crossTenantQuery()
	} else {
		p.query()
	}

	lex := lexer{src: sql, off: q.Pos()}
	var hdr [1 + binary.MaxVarintLen64]byte
	for {
		t := lex.next()
		if t.kind == tEOF || t.kind == tSemicolon {
			break
		}
		text := t.text
		//exhaustive:ignore
		switch t.kind {
		case tIdent:
			if _, ok := p.folded[t.pos]; ok {
				text = upperASCII(text)
			}
		case tBytes:
			text = upperASCII(text)
		}
		hdr[0] = byte(t.kind)
		n := binary.PutUvarint(hdr[1:], uint64(len(text)))
		_, _ = w.Write(hdr[:1+n])
		if len(text) > 0 {
			_, _ = io.WriteString(w, text)
		}
	}
}
