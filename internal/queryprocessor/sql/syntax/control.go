package syntax

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
)

// ControlObject is the kind of the object of PAUSE and RESUME.
type ControlObject uint8

// The kinds of the objects of PAUSE and RESUME.
const (
	ControlConsumer ControlObject = iota + 1
	ControlQueue
	ControlSchedule
)

// controlObjects holds the keyword of each kind of the object of PAUSE and
// RESUME, and the kinds of the statements that pause and resume it.
var controlObjects = []struct {
	word          dberr.ConstMsg
	object        ControlObject
	pause, resume statements.Kind
}{
	{"CONSUMER", ControlConsumer, statements.PauseConsumer, statements.ResumeConsumer},
	{"QUEUE", ControlQueue, statements.PauseQueue, statements.ResumeQueue},
	{"SCHEDULE", ControlSchedule, statements.PauseSchedule, statements.ResumeSchedule},
}

// PauseTarget is PAUSE { CONSUMER | QUEUE | SCHEDULE } <name>.
type PauseTarget struct {
	At     int
	Object ControlObject
	Name   *ObjectName
}

// ResumeTarget is RESUME { CONSUMER | QUEUE | SCHEDULE } <name>.
type ResumeTarget struct {
	At     int
	Object ControlObject
	Name   *ObjectName
}

// Pos returns the offset of PAUSE.
func (n *PauseTarget) Pos() int { return n.At }

// Pos returns the offset of RESUME.
func (n *ResumeTarget) Pos() int { return n.At }

// Kind returns statements.PauseConsumer, statements.PauseQueue, or
// statements.PauseSchedule.
func (n *PauseTarget) Kind() statements.Kind { return controlObjects[n.Object-1].pause }

// Kind returns statements.ResumeConsumer, statements.ResumeQueue, or
// statements.ResumeSchedule.
func (n *ResumeTarget) Kind() statements.Kind { return controlObjects[n.Object-1].resume }

// controlObject returns the kind of the object whose keyword the token
// after PAUSE or RESUME is, or 0 for another token, such as JOB.
func (p *parser) controlObject() ControlObject {
	for _, o := range controlObjects {
		if isWord(p.peekAt(1), string(o.word)) {
			return o.object
		}
	}
	return 0
}

// pauseOrResume parses PAUSE or RESUME of the object o: the keyword, the
// keyword of the kind of the object, and its name.
func (p *parser) pauseOrResume(o ControlObject) (at int, name *ObjectName) {
	at = p.advance().pos
	switch o {
	case ControlConsumer:
		p.expectKeyword("CONSUMER")
		name = p.objectName("the name of a consumer")
	case ControlQueue:
		p.expectKeyword("QUEUE")
		name = p.objectName("the name of a queue")
	case ControlSchedule:
		p.expectKeyword("SCHEDULE")
		name = p.objectName("the name of a schedule")
	}
	return at, name
}

// pause parses PAUSE { CONSUMER | QUEUE | SCHEDULE } <name>.
func (p *parser) pause(o ControlObject) *PauseTarget {
	at, name := p.pauseOrResume(o)
	return &PauseTarget{At: at, Object: o, Name: name}
}

// resume parses RESUME { CONSUMER | QUEUE | SCHEDULE } <name>.
func (p *parser) resume(o ControlObject) *ResumeTarget {
	at, name := p.pauseOrResume(o)
	return &ResumeTarget{At: at, Object: o, Name: name}
}

// PauseOutbox is PAUSE OUTBOX, or RESUME OUTBOX when Resume is true.
type PauseOutbox struct {
	At     int
	Resume bool
}

// Pos returns the offset of PAUSE or RESUME.
func (n *PauseOutbox) Pos() int { return n.At }

// Kind returns statements.PauseOutbox, or statements.ResumeOutbox.
func (n *PauseOutbox) Kind() statements.Kind {
	if n.Resume {
		return statements.ResumeOutbox
	}
	return statements.PauseOutbox
}

// DropOutbox is DROP OUTBOX { FROM | TO } { TENANT <type> <expr> | GLOBAL }
// [ON <stream|queue>]. To is true for TO, and false for FROM. TenantType
// and Tenant are the tenant type and the tenant ID of TENANT, and both are
// nil for GLOBAL. On is nil without ON.
type DropOutbox struct {
	At         int
	To         bool
	TenantType *ObjectName
	Tenant     Expr
	On         *ObjectName
}

// Pos returns the offset of DROP.
func (n *DropOutbox) Pos() int { return n.At }

// Kind returns statements.DropOutbox.
func (*DropOutbox) Kind() statements.Kind { return statements.DropOutbox }

func (*PauseTarget) syntaxNode()     {}
func (*ResumeTarget) syntaxNode()    {}
func (*PauseOutbox) syntaxNode()     {}
func (*PauseBackground) syntaxNode() {}
func (*DropOutbox) syntaxNode()      {}
func (*KillQuery) syntaxNode()       {}
func (*KillWatch) syntaxNode()       {}

// KillQuery is KILL QUERY <expr>.
type KillQuery struct {
	At int
	ID Expr
}

// Pos returns the offset of KILL.
func (n *KillQuery) Pos() int { return n.At }

// Kind returns statements.KillQuery.
func (*KillQuery) Kind() statements.Kind { return statements.KillQuery }

// parseKillQuery parses KILL QUERY <expr>.
func parseKillQuery(p *parser) *KillQuery {
	at := p.advance().pos
	p.expectKeyword("QUERY")
	return &KillQuery{At: at, ID: p.expr()}
}

// KillWatch is KILL WATCH <expr>.
type KillWatch struct {
	At int
	ID Expr
}

// Pos returns the offset of KILL.
func (n *KillWatch) Pos() int { return n.At }

// Kind returns statements.KillWatch.
func (*KillWatch) Kind() statements.Kind { return statements.KillWatch }

// parseKillWatch parses KILL WATCH <expr>.
func parseKillWatch(p *parser) *KillWatch {
	at := p.advance().pos
	p.expectKeyword("WATCH")
	return &KillWatch{At: at, ID: p.expr()}
}

// PauseBackground is PAUSE BACKGROUND, or RESUME BACKGROUND when Resume is true.
type PauseBackground struct {
	At     int
	Resume bool
}

// Pos returns the offset of PAUSE or RESUME.
func (n *PauseBackground) Pos() int { return n.At }

// Kind returns statements.PauseBackground, or statements.ResumeBackground.
func (n *PauseBackground) Kind() statements.Kind {
	if n.Resume {
		return statements.ResumeBackground
	}
	return statements.PauseBackground
}

// pauseBackground parses PAUSE BACKGROUND or RESUME BACKGROUND.
func pauseBackground(p *parser) *PauseBackground {
	n := &PauseBackground{At: p.peek().pos, Resume: isWord(p.advance(), "RESUME")}
	p.expectKeyword("BACKGROUND")
	return n
}

// pauseOutbox parses PAUSE OUTBOX or RESUME OUTBOX.
func (p *parser) pauseOutbox() *PauseOutbox {
	n := &PauseOutbox{At: p.peek().pos, Resume: isWord(p.advance(), "RESUME")}
	p.expectKeyword("OUTBOX")
	return n
}

// dropOutbox parses DROP OUTBOX { FROM | TO } { TENANT <type> <expr> |
// GLOBAL } [ON <stream|queue>].
func (p *parser) dropOutbox() *DropOutbox {
	n := &DropOutbox{At: p.advance().pos}
	p.expectKeyword("OUTBOX")
	switch {
	case p.acceptKeyword("TO"):
		n.To = true
	case p.acceptKeyword("FROM"):
	default:
		p.unexpected("FROM or TO")
	}
	switch {
	case p.acceptKeyword("TENANT"):
		n.TenantType = p.objectName("the name of a tenant type")
		n.Tenant = p.expr()
	case p.acceptKeyword("GLOBAL"):
	default:
		p.unexpected("TENANT or GLOBAL")
	}
	if p.acceptKeyword("ON") {
		n.On = p.objectName("the name of a stream or a queue")
	}
	return n
}
