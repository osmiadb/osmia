package syntax

import "github.com/osmiadb/osmia/internal/gen/defs/statements"

// JobControlOp identifies the operation of a job control statement.
type JobControlOp uint8

const (
	// JobControlPause represents PAUSE JOB.
	JobControlPause JobControlOp = iota + 1
	// JobControlResume represents RESUME JOB.
	JobControlResume
	// JobControlKill represents KILL JOB.
	JobControlKill
)

// JobControl is { PAUSE | RESUME | KILL } JOB <expr>.
type JobControl struct {
	At int
	Op JobControlOp
	ID Expr
}

// Pos returns the byte offset of PAUSE, RESUME, or KILL.
func (n *JobControl) Pos() int { return n.At }

// Kind returns statements.PauseJob, statements.ResumeJob, or statements.KillJob.
func (n *JobControl) Kind() statements.Kind {
	switch n.Op {
	case JobControlPause:
		return statements.PauseJob
	case JobControlResume:
		return statements.ResumeJob
	case JobControlKill:
		return statements.KillJob
	default:
		return statements.Kind{}
	}
}

func (*JobControl) syntaxNode() {}

// parseJobControl parses { PAUSE | RESUME | KILL } JOB <expr>.
func parseJobControl(p *parser, op JobControlOp) *JobControl {
	at := p.advance().pos
	p.expectKeyword("JOB")
	return &JobControl{At: at, Op: op, ID: p.expr()}
}
