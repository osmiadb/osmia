package syntax

import (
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
	word          string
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
		if isWord(p.peekAt(1), o.word) {
			return o.object
		}
	}
	return 0
}

// pauseOrResume parses PAUSE or RESUME of the object o: the keyword, the
// keyword of the kind of the object, and its name.
func (p *parser) pauseOrResume(o ControlObject) (at int, name *ObjectName) {
	at = p.advance().pos
	p.expectKeyword(controlObjects[o-1].word)
	switch o {
	case ControlConsumer:
		name = p.objectName("the name of a consumer")
	case ControlQueue:
		name = p.objectName("the name of a queue")
	case ControlSchedule:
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
