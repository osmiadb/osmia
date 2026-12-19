package syntax

type LiteralKind uint8

type LiteralText struct{ s string }

func NewLiteralText(s string) LiteralText { return LiteralText{s: s} }
func (t LiteralText) Raw() string         { return t.s }
func (t LiteralText) Len() int            { return len(t.s) }
func (t LiteralText) IsEmpty() bool       { return t.s == "" }

type Literal struct {
	At   int
	Kind LiteralKind
	Text LiteralText
}

type TypedLiteral struct {
	At   int
	Text LiteralText
}

type Ident struct{ Name string }

func (i Ident) IdentName() string { return i.Name }
