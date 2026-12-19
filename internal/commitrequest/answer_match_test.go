package commitrequest_test

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
)

// Match calls the case of the kind of the answer, with the answer, and
// passes the error of an Unknown answer. An Unknown answer without an error,
// and an answer of no kind, reach the case Unknown with an error, so that no caller
// takes such an answer for a success.
func TestMatchCallsTheFunctionOfTheKind(t *testing.T) {
	cause := errors.New("the journal did not confirm the entry")
	match := func(ans commitrequest.Answer) (string, error) {
		type out struct {
			name string
			err  error
		}
		got := ans.Match(commitrequest.AnswerCases[out]{
			Committed:  func(a commitrequest.Answer) out { return out{name: "committed", err: check(a, ans)} },
			Aborted:    func(a commitrequest.Answer) out { return out{name: "aborted", err: check(a, ans)} },
			BuildAgain: func(a commitrequest.Answer) out { return out{name: "build again", err: check(a, ans)} },
			Unknown:    func(err error) out { return out{name: "unknown", err: err} },
		})
		return got.name, got.err
	}
	for _, tc := range []struct {
		ans     commitrequest.Answer
		name    string
		wantErr bool
	}{
		{commitrequest.Answer{Kind: commitrequest.Committed, LSN: 7}, "committed", false},
		{commitrequest.Answer{Kind: commitrequest.Aborted, LSN: 5, Reason: commitrequest.Conflict}, "aborted", false},
		{commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: 9}, "build again", false},
		{commitrequest.Answer{Kind: commitrequest.Unknown, Err: cause}, "unknown", true},
		{commitrequest.Answer{Kind: commitrequest.Unknown}, "unknown", true},
		{commitrequest.Answer{}, "unknown", true},
		{commitrequest.Answer{Kind: commitrequest.Unknown + 1}, "unknown", true},
	} {
		name, err := match(tc.ans)
		if name != tc.name {
			t.Errorf("the answer of the kind %d went to %s, want %s", tc.ans.Kind, name, tc.name)
		}
		if (err != nil) != tc.wantErr {
			t.Errorf("the answer of the kind %d gave the error %v, want an error: %t", tc.ans.Kind, err, tc.wantErr)
		}
		if tc.ans.Err != nil && !errors.Is(err, tc.ans.Err) {
			t.Errorf("an Unknown answer gave the error %v, want its own error %v", err, tc.ans.Err)
		}
	}
}

// check returns an error when Match passed a, and not the answer want.
func check(a, want commitrequest.Answer) error {
	if a.Kind != want.Kind || a.LSN != want.LSN || a.Catalog != want.Catalog || a.Reason != want.Reason {
		return errors.New("match passed another answer")
	}
	return nil
}
