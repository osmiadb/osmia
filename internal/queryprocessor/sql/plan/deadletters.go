package plan

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// dead_letters(<consumer>) reads the DLQ of a Consumer. A read of every
// tenant, which a Query without a tenant ID makes, reads the DLQ of each
// tenant, unless WHERE has the term tenant IS NULL or tenant = <value>, as
// a read of a Stream does: the read is then a read of one tenant. EXPLAIN
// shows no row for it, as for scheduled_events(), so its reads have no
// source, and a conflict on them names no read.

// DeadLetterScan gives the events of the DLQ of a Consumer, each with the
// columns of catalog.DeadLetterColumns.
type DeadLetterScan struct {
	Source bind.DeadLetters
	// Pinned is true when WHERE makes a read of every tenant a read of one
	// tenant: of the events with no tenant when TenantNull is true, and
	// else of the tenant of the value of Tenant.
	Pinned     bool
	TenantNull bool
	Tenant     *bind.Expr
}

// Inputs returns no node.
func (*DeadLetterScan) Inputs() []Node { return nil }

// Width returns the number of the columns of the events of a DLQ.
func (*DeadLetterScan) Width() int { return len(catalog.DeadLetterColumns()) }

func init() {
	registerSource(func(s *bind.DeadLetters, _ bind.FromItem, at Place, ctx fromContext) Node {
		scan := &DeadLetterScan{Source: *s}
		if s.Every {
			scan.Pinned, scan.TenantNull, scan.Tenant = pinnedTenant(terms(ctx.where), at)
		}
		return scan
	})
}

// DeadLetterPage is the read of the events of a DLQ by a paginated SELECT,
// which reads one tenant, or the events with no tenant. A read in the order
// of dead_lettered_at and then of event_id reads the keys of the DLQ of the
// tenant, which hold those two in that order.
type DeadLetterPage struct {
	Scan *DeadLetterScan
	// AtKey is the position of the item dead_lettered_at in the ORDER BY,
	// and IDKey the position of the item event_id, or -1.
	AtKey, IDKey int
}

// deadLetterPage returns the read of the paginated SELECT whose scan is s,
// and whose ORDER BY, with event_id at its end or before, is order.
func deadLetterPage(s *DeadLetterScan, order []bind.SortKey) *DeadLetterPage {
	p := &DeadLetterPage{Scan: s, AtKey: -1, IDKey: -1}
	for k, key := range order {
		switch slot := key.Value.Slot; {
		case slot == catalog.DeadLetteredAtColumn && p.AtKey < 0:
			p.AtKey = k
		case slot == catalog.EventIDColumn && p.IDKey < 0:
			p.IDKey = k
		}
	}
	return p
}

// keyOrder returns how the order of the keys of the DLQ relates to order.
// The read has one tenant, so an item tenant has one value and orders
// nothing. The order is the order of the keys only when the other items are
// dead_lettered_at and then event_id, in one direction.
func (p *DeadLetterPage) keyOrder(order []bind.SortKey) KeyOrder {
	var keys []bind.SortKey
	for _, k := range order {
		if k.Value.Slot != catalog.TenantColumn {
			keys = append(keys, k)
		}
	}
	index := []int{catalog.DeadLetteredAtColumn, catalog.EventIDColumn}
	if len(keys) != len(index) {
		return NoKeyOrder
	}
	for i, k := range keys {
		if k.Value.Slot != index[i] || k.Desc != keys[0].Desc {
			return NoKeyOrder
		}
	}
	if keys[0].Desc {
		return ReverseKeyOrder
	}
	return ForwardKeyOrder
}

// DeadLetterMatch is the read of a REDRIVE or a DELETE FROM dead_letters():
// the keys of the DLQ of the Consumer of one tenant, in the order of
// dead_lettered_at and then of event_id, which the terms of WHERE that
// compare dead_lettered_at with a value fixed for the statement narrow.
// EXPLAIN shows no row for it, as for a read of dead_letters().
type DeadLetterMatch struct {
	bind.DeadLetterMatch
	// Lower and Upper bound dead_lettered_at.
	Lower, Upper []Bound
}

// RedriveConsumer is the plan of a REDRIVE CONSUMER.
type RedriveConsumer struct {
	Subplans
	DeadLetterMatch
}

// DeleteDeadLetters is the plan of a DELETE FROM dead_letters().
type DeleteDeadLetters struct {
	Subplans
	DeadLetterMatch
	bind.Returning
}

func (*RedriveConsumer) planned()   {}
func (*DeleteDeadLetters) planned() {}

// deadLetterMatch returns the read of the bound match m.
func deadLetterMatch(m bind.DeadLetterMatch) DeadLetterMatch {
	lower, upper := streamBounds(terms(m.Where), Place{}, catalog.DeadLetteredAtColumn)
	return DeadLetterMatch{DeadLetterMatch: m, Lower: lower, Upper: upper}
}
