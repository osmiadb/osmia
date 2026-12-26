package adjudicator

import (
	"github.com/osmiadb/osmia/internal/adjudicator/internal/entrywrites"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// DeriveEntryWrites deterministically derives the tracked write ranges of
// mutations for CommitHistory.
func DeriveEntryWrites(mutations []logentry.Mutation) []commitrequest.Range {
	return entrywrites.Derive(mutations)
}
