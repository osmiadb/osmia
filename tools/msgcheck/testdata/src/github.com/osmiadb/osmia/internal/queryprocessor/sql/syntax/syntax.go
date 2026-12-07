package syntax

type LiteralKind uint8

type Literal struct {
	At   int
	Kind LiteralKind
	Text string
}

type TypedLiteral struct {
	At   int
	Text string
}
