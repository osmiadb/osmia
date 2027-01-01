package commitrequest

import (
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// CommitOutcome reports whether the requested write entry committed, has an
// unknown fate after entering the commit call, or never commits.
//
//sumtype:decl
type CommitOutcome interface {
	commitOutcome()
}

// OutcomeCommitted means the Journal committed the requested write entry. A
// later failure, such as the end of the context while waiting for apply, does
// not change this outcome.
type OutcomeCommitted struct{}

// OutcomeUnknown means the requested write entry entered commit and its fate
// is not known. entryLSN holds the LSN of the entry when positive.
type OutcomeUnknown struct {
	entryLSN opt.Val[logentry.LSN]
}

// OutcomeAborted means no entry of the request ever commits.
type OutcomeAborted struct{}

func (OutcomeCommitted) commitOutcome() {}
func (OutcomeUnknown) commitOutcome()   {}
func (OutcomeAborted) commitOutcome()   {}

// OutcomeUnknownOf returns an OutcomeUnknown carrying ticket.LSN() only when
// ticket.LSN() > 0, and None otherwise (covering both the zero Ticket and any
// non-zero Term with zero LSN).
func OutcomeUnknownOf(ticket logentry.Ticket) OutcomeUnknown {
	if lsn := ticket.LSN(); lsn > 0 {
		return OutcomeUnknown{entryLSN: opt.Some(lsn)}
	}
	return OutcomeUnknown{entryLSN: opt.None[logentry.LSN]()}
}

// OutcomeCases holds one function for each CommitOutcome case. exhaustruct
// fails on a literal that omits a field, so each caller handles every case.
//
//exhaustruct:enforce
type OutcomeCases[R any] struct {
	Committed func() R
	Unknown   func(opt.Val[logentry.LSN]) R
	Aborted   func() R
}

// MatchOutcome dispatches o to the matching handler in c. A nil outcome routes
// to Unknown with None because it never proves the entry did not commit.
func MatchOutcome[R any](o CommitOutcome, c OutcomeCases[R]) R {
	switch v := o.(type) {
	case OutcomeCommitted:
		return c.Committed()
	case OutcomeUnknown:
		return c.Unknown(v.entryLSN)
	case OutcomeAborted:
		return c.Aborted()
	case nil:
		return c.Unknown(opt.None[logentry.LSN]())
	}
	return c.Unknown(opt.None[logentry.LSN]())
}
