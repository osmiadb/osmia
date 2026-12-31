package commitrequest_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestOutcomeUnknownOfAndMatchOutcome(t *testing.T) {
	type matched struct {
		kind string
		lsn  opt.Val[logentry.LSN]
	}
	match := func(o commitrequest.CommitOutcome) matched {
		return commitrequest.MatchOutcome(o, commitrequest.OutcomeCases[matched]{
			Committed: func() matched {
				return matched{kind: "committed", lsn: opt.None[logentry.LSN]()}
			},
			Unknown: func(lsn opt.Val[logentry.LSN]) matched {
				return matched{kind: "unknown", lsn: lsn}
			},
			Aborted: func() matched {
				return matched{kind: "aborted", lsn: opt.None[logentry.LSN]()}
			},
		})
	}

	for _, tc := range []struct {
		name    string
		outcome commitrequest.CommitOutcome
		want    matched
	}{
		{
			name:    "committed",
			outcome: commitrequest.OutcomeCommitted{},
			want:    matched{kind: "committed", lsn: opt.None[logentry.LSN]()},
		},
		{
			name:    "aborted",
			outcome: commitrequest.OutcomeAborted{},
			want:    matched{kind: "aborted", lsn: opt.None[logentry.LSN]()},
		},
		{
			name:    "unknown_zero_ticket",
			outcome: commitrequest.OutcomeUnknownOf(logentry.Ticket{}),
			want:    matched{kind: "unknown", lsn: opt.None[logentry.LSN]()},
		},
		{
			name:    "unknown_nonzero_term_zero_lsn",
			outcome: commitrequest.OutcomeUnknownOf(logentry.NewTicket(1, 0)),
			want:    matched{kind: "unknown", lsn: opt.None[logentry.LSN]()},
		},
		{
			name:    "unknown_positive_lsn",
			outcome: commitrequest.OutcomeUnknownOf(logentry.NewTicket(2, 17)),
			want:    matched{kind: "unknown", lsn: opt.Some(logentry.LSN(17))},
		},
		{
			name:    "nil_routes_to_unknown_none",
			outcome: nil,
			want:    matched{kind: "unknown", lsn: opt.None[logentry.LSN]()},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := match(tc.outcome); got != tc.want {
				t.Fatalf("MatchOutcome(%#v) = %+v, want %+v", tc.outcome, got, tc.want)
			}
		})
	}
}
