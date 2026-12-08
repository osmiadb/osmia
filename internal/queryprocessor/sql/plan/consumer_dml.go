package plan

import "github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"

// Settle is the plan of an ACK, a NAK, or a TERM. It reads the ranges of the
// scans of the subqueries of its expressions, and no key of the delivery
// that it settles.
type Settle struct {
	Subplans
	bind.Settle
}

func (*Settle) planned() {}

// SeekConsumer is the plan of a SEEK CONSUMER. It reads the ranges of the
// scans of the subqueries of its expression, and no key of the Consumer: the
// SEEK takes effect on the state at the commit.
type SeekConsumer struct {
	Subplans
	bind.SeekConsumer
}

func (*SeekConsumer) planned() {}
