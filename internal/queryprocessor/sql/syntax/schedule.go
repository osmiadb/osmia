package syntax

import (
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
)

// CreateSchedule is CREATE SCHEDULE [IF NOT EXISTS] <schedule> [SET
// <setting>, ...]. The parser takes a statement with no SET clause, so that
// the binder refuses a Schedule with no cron with its reason.
type CreateSchedule struct {
	At          int
	IfNotExists bool
	Name        *ObjectName
	// Settings is nil when the statement writes no settings clause.
	Settings     []*Setting
	SettingsForm SettingsForm
}

// AlterSchedule is ALTER SCHEDULE <schedule> SET <setting>, ....
type AlterSchedule struct {
	At           int
	Name         *ObjectName
	Settings     []*Setting
	SettingsForm SettingsForm
}

// DropSchedule is DROP SCHEDULE [IF EXISTS] <schedule> [CASCADE]. CASCADE
// drops what DROP SCHEDULE drops without it.
type DropSchedule struct {
	At       int
	IfExists bool
	Name     *ObjectName
	Cascade  bool
}

// TriggerSchedule is TRIGGER SCHEDULE <schedule> [AT <time>] [RETURNING
// <item>, ...].
type TriggerSchedule struct {
	At   int
	Name *ObjectName
	// Time is nil when the statement has no AT.
	Time Expr
	// Returning is nil when the statement has no RETURNING.
	Returning []*SelectItem
}

// Pos returns the offset of CREATE.
func (n *CreateSchedule) Pos() int { return n.At }

// Pos returns the offset of ALTER.
func (n *AlterSchedule) Pos() int { return n.At }

// Pos returns the offset of DROP.
func (n *DropSchedule) Pos() int { return n.At }

// Pos returns the offset of TRIGGER.
func (n *TriggerSchedule) Pos() int { return n.At }

// Kind returns statements.CreateSchedule.
func (*CreateSchedule) Kind() statements.Kind { return statements.CreateSchedule }

// Kind returns statements.AlterSchedule.
func (*AlterSchedule) Kind() statements.Kind { return statements.AlterSchedule }

// Kind returns statements.DropSchedule.
func (*DropSchedule) Kind() statements.Kind { return statements.DropSchedule }

// Kind returns statements.TriggerSchedule.
func (*TriggerSchedule) Kind() statements.Kind { return statements.TriggerSchedule }

func (*CreateSchedule) syntaxNode()  {}
func (*AlterSchedule) syntaxNode()   {}
func (*DropSchedule) syntaxNode()    {}
func (*TriggerSchedule) syntaxNode() {}

// createSchedule parses CREATE SCHEDULE [IF NOT EXISTS] <schedule> [SET
// <setting>, ...].
func (p *parser) createSchedule() *CreateSchedule {
	c := &CreateSchedule{At: p.advance().pos}
	p.expectKeyword("SCHEDULE")
	c.IfNotExists = p.ifNotExists()
	c.Name = p.objectName("the name of a schedule")
	c.Settings, c.SettingsForm = p.parseOptionalCreateSettings()
	return c
}

// alterSchedule parses ALTER SCHEDULE <schedule> SET <setting>, ....
func (p *parser) alterSchedule() *AlterSchedule {
	a := &AlterSchedule{At: p.advance().pos}
	p.expectKeyword("SCHEDULE")
	a.Name = p.objectName("the name of a schedule")
	a.Settings, a.SettingsForm = p.parseAlterSettings()
	return a
}

// dropSchedule parses DROP SCHEDULE [IF EXISTS] <schedule> [CASCADE].
func (p *parser) dropSchedule() *DropSchedule {
	d := &DropSchedule{At: p.advance().pos}
	p.expectKeyword("SCHEDULE")
	d.IfExists = p.ifExists()
	d.Name = p.objectName("the name of a schedule")
	d.Cascade = p.acceptKeyword("CASCADE")
	return d
}

// triggerSchedule parses TRIGGER SCHEDULE <schedule> [AT <expression>]
// [RETURNING <item>, ...].
func (p *parser) triggerSchedule() *TriggerSchedule {
	tr := &TriggerSchedule{At: p.advance().pos}
	p.expectKeyword("SCHEDULE")
	tr.Name = p.objectName("the name of a schedule")
	if p.acceptKeyword("AT") {
		tr.Time = p.expr()
	}
	tr.Returning = p.returning()
	return tr
}
