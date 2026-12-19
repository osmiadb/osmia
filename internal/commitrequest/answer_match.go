package commitrequest

import (
	"errors"
	"fmt"
)

// AnswerCases holds one function for each Kind of an Answer. exhaustruct
// fails on a literal of it that leaves out a Kind, so each caller of Match
// handles every Kind.
//
//exhaustruct:enforce
type AnswerCases[R any] struct {
	Committed  func(Answer) R
	Aborted    func(Answer) R
	BuildAgain func(Answer) R
	// Unknown gets the error of an Unknown answer.
	Unknown func(err error) R
}

// Match returns the result of the function of c for the Kind of ans. The
// function Unknown also gets an error for an Unknown answer without one,
// and for an answer of no Kind of the list, because the outcome of the
// request of such an answer is not known either.
func (ans Answer) Match[R any](c AnswerCases[R]) R {
	switch ans.Kind {
	case Committed:
		return c.Committed(ans)
	case Aborted:
		return c.Aborted(ans)
	case BuildAgain:
		return c.BuildAgain(ans)
	case Unknown:
		if ans.Err == nil {
			return c.Unknown(errors.New("the answer to a commit request is unknown, and has no error"))
		}
		return c.Unknown(ans.Err)
	}
	return c.Unknown(fmt.Errorf("the answer to a commit request has the kind %d, which is not a kind of answer", ans.Kind))
}
