package syntax

import "github.com/osmiadb/osmia/internal/gen/defs/statements"

// CreateConsumer is CREATE CONSUMER.
type CreateConsumer struct {
	At          int
	IfNotExists bool
	Name        *ObjectName
	Stream      *ObjectName
	// StartAt is ConsumerStartNone when the statement has no START AT clause;
	// otherwise it is ConsumerStartLatest, ConsumerStartEarliest, or
	// ConsumerStartTimestamp (with StartValue).
	StartAt    ConsumerStart
	StartValue Expr
	// WithSettings is true when settings were written after WITH (...).
	WithSettings bool
	// Settings is nil when the statement writes no settings.
	Settings []*Setting
}

// ConsumerStart is the initial position of a CREATE CONSUMER.
type ConsumerStart uint8

// The initial positions of a CREATE CONSUMER.
const (
	ConsumerStartNone ConsumerStart = iota
	ConsumerStartEarliest
	ConsumerStartLatest
	ConsumerStartTimestamp
)

// AlterConsumer is ALTER CONSUMER ... SET (...). Settings is not empty.
type AlterConsumer struct {
	At       int
	Name     *ObjectName
	Settings []*Setting
}

// DropConsumer is DROP CONSUMER. CASCADE drops what DROP CONSUMER drops
// without it.
type DropConsumer struct {
	At       int
	IfExists bool
	Name     *ObjectName
	Cascade  bool
}

// Pos returns the offset of CREATE.
func (n *CreateConsumer) Pos() int { return n.At }

// Pos returns the offset of ALTER.
func (n *AlterConsumer) Pos() int { return n.At }

// Pos returns the offset of DROP.
func (n *DropConsumer) Pos() int { return n.At }

// Kind returns statements.CreateConsumer.
func (*CreateConsumer) Kind() statements.Kind { return statements.CreateConsumer }

// Kind returns statements.AlterConsumer.
func (*AlterConsumer) Kind() statements.Kind { return statements.AlterConsumer }

// Kind returns statements.DropConsumer.
func (*DropConsumer) Kind() statements.Kind { return statements.DropConsumer }

// createConsumer parses CREATE CONSUMER [IF NOT EXISTS] <consumer> ON
// <stream> [START AT { LATEST | EARLIEST | TIMESTAMP <expression> }]
// [WITH (<setting>, ...)], or (<setting>, ...) without WITH when it has no
// START AT.
func (p *parser) createConsumer() *CreateConsumer {
	c := &CreateConsumer{At: p.advance().pos}
	p.expectKeyword("CONSUMER")
	if isWord(p.peek(), "IF") && p.isKeywordAt(1, "NOT") {
		p.advance()
		p.advance()
		p.expectKeyword("EXISTS")
		c.IfNotExists = true
	}
	c.Name = p.objectName("the name of a consumer")
	p.expectKeyword("ON")
	c.Stream = p.objectName("the name of a stream")
	if p.acceptKeyword("START") {
		p.expectKeyword("AT")
		switch t := p.peek(); {
		case p.acceptKeyword("EARLIEST"):
			c.StartAt = ConsumerStartEarliest
		case p.acceptKeyword("LATEST"):
			c.StartAt = ConsumerStartLatest
		case isWord(t, "TIMESTAMP") && p.peekAt(1).kind == tString:
			c.StartAt, c.StartValue = ConsumerStartTimestamp, p.expr()
		case p.acceptKeyword("TIMESTAMP"):
			c.StartAt, c.StartValue = ConsumerStartTimestamp, p.expr()
		default:
			p.unexpected("LATEST, EARLIEST, or TIMESTAMP")
		}
	}
	if p.acceptKeyword("WITH") {
		c.WithSettings = true
		c.Settings = p.settings()
	} else if c.StartAt == ConsumerStartNone && p.peek().kind == tLParen {
		c.Settings = p.settings()
	}
	return c
}

// alterConsumer parses ALTER CONSUMER <consumer> SET (<setting>, ...).
func (p *parser) alterConsumer() *AlterConsumer {
	a := &AlterConsumer{At: p.advance().pos}
	p.expectKeyword("CONSUMER")
	a.Name = p.objectName("the name of a consumer")
	p.expectKeyword("SET")
	a.Settings = p.settings()
	return a
}

// dropConsumer parses DROP CONSUMER [IF EXISTS] <consumer> [CASCADE].
func (p *parser) dropConsumer() *DropConsumer {
	d := &DropConsumer{At: p.advance().pos}
	p.expectKeyword("CONSUMER")
	if isWord(p.peek(), "IF") && isWord(p.peekAt(1), "EXISTS") {
		p.advance()
		p.advance()
		d.IfExists = true
	}
	d.Name = p.objectName("the name of a consumer")
	d.Cascade = p.acceptKeyword("CASCADE")
	return d
}
