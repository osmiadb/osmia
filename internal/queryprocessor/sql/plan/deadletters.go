package plan

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// dead_letters(<consumer|queue>) reads the DLQ of a Consumer or a Queue. A
// read of every tenant, which a CROSS TENANT query makes, reads the DLQ of
// each tenant. Its row of EXPLAIN names the Consumer or the Queue, with the
// key DEAD_LETTERED_AT.

// The names of the columns of the events of a DLQ that narrow its read.
const deadLetteredAtName = "_dead_lettered_at"

// DeadLetterScan gives the events of the DLQ of a Consumer or a Queue, each
// with the columns of catalog.DeadLetterSystemColumns and then the columns
// of the events.
type DeadLetterScan struct {
	Source bind.DeadLetters
	// At is the offset of the item in the text of the statement.
	At int
}

// Inputs returns no node.
func (*DeadLetterScan) Inputs() []Node { return nil }

// Width returns the number of the columns of the events of a DLQ.
func (s *DeadLetterScan) Width() int {
	return len(catalog.DeadLetterSystemColumns()) + len(s.Source.Events.Columns)
}

func init() {
	registerSource(func(s *bind.DeadLetters, item bind.FromItem, _ Place, _ fromContext) Node {
		return &DeadLetterScan{Source: *s, At: item.At}
	})
}

// ReadName returns the name of the read of the scan s, as EXPLAIN shows it.
// A scan is the source of its reads.
func (s *DeadLetterScan) ReadName() catalog.ReadName {
	n := deadLetterReadName(s.Source)
	n.Path = s.Source.As
	return n
}

// deadLetterReadName returns the name of a read of the DLQ d, with no range
// and no path.
func deadLetterReadName(d bind.DeadLetters) catalog.ReadName {
	objectType := catalog.ObjectConsumer
	if d.Kind == catalog.KindQueue {
		objectType = catalog.ObjectQueue
	}
	return catalog.ReadName{ObjectType: objectType, Schema: d.Schema, Object: d.Object, KeyType: catalog.KeyTypeDeadLetteredAt}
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
// The read has one tenant, so an item of the column of TENANT KEY has one
// value and orders nothing. The order is the order of the keys only when
// the other items are _dead_lettered_at and then _event_id, in one
// direction.
func (p *DeadLetterPage) keyOrder(order []bind.SortKey) KeyOrder {
	tenant := tenantSlot(p.Scan.Source.Events, len(catalog.DeadLetterSystemColumns()))
	var keys []bind.SortKey
	for _, k := range order {
		if k.Value.Slot != tenant {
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
// EXPLAIN shows its row as for a read of dead_letters(), without a path.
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

// ReadName returns the name of the read of m, as EXPLAIN shows it. The match
// is the source of its reads.
func (m *DeadLetterMatch) ReadName() catalog.ReadName {
	n := deadLetterReadName(m.Source)
	if len(m.Lower)+len(m.Upper) > 0 {
		n.RangeColumns = []string{deadLetteredAtName}
	}
	return n
}

// deadLetterMatch returns the read of the bound match m.
func deadLetterMatch(m bind.DeadLetterMatch) DeadLetterMatch {
	lower, upper := streamBounds(terms(m.Where), Place{}, catalog.DeadLetteredAtColumn)
	return DeadLetterMatch{DeadLetterMatch: m, Lower: lower, Upper: upper}
}

// tenantSlot returns the slot of the column of TENANT KEY of the events e
// in a read whose columns of the events start at the slot base, or -1 when
// the events have no TENANT KEY.
func tenantSlot(e *catalog.EventSchema, base int) int {
	if !e.HasTenant() {
		return -1
	}
	pos, _ := e.ColumnIndex(e.TenantColumn)
	return base + pos
}
