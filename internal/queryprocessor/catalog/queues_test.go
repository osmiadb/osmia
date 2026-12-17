package catalog

import (
	"errors"
	"math"
	"reflect"
	"strconv"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// typedEvents returns the definition of events with the TENANT KEY column
// workspace_id of the tenant type 40, the columns invoice_id and amount, a
// CHECK constraint that the DB named, and a default LINK of invoice_id to
// the table public.invoices (ID 30).
func typedEvents() EventSchema {
	return EventSchema{
		Columns: []Column{
			{ID: 1, Name: "workspace_id", Type: tenantType(40, stringType)},
			{ID: 3, Name: "invoice_id", Type: int64Type},
			{ID: 4, Name: "amount", Type: nullInt64, Default: &Expression{SQL: "0"}},
			{ID: 5, Name: "note", Type: nullString, HasOriginDefault: true, OriginDefault: []byte{2, 'x'}},
		},
		MaxColumnID:     5,
		MaxConstraintID: 2,
		MaxLinkID:       1,
		TenantColumn:    1,
		TenantType:      40,
		Checks:          []Check{{ID: 2, Name: "_amount_check", Condition: Expression{SQL: "amount >= 0"}}},
		Links:           []Link{{ID: 1, Name: "invoice", Columns: []ColumnID{3}, TargetTable: 30, TargetSchema: "public", TargetName: "invoices"}},
	}
}

// newQueue returns the definition of the Queue id with the events of
// typedEvents and the default settings of a Queue with TENANT KEY.
func newQueue(id ObjectID) *Queue {
	return &Queue{
		ID: id, Schema: typedEvents(),
		MaxInflightPerTenant: 16, AckWaitMicros: 30_000_000, MaxDeliver: 20, MaxDefer: ConsumerMaxDeferDefault,
		RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 300_000_000,
	}
}

// someQueues are definitions of Queues that a build can read and write: the
// default one with TENANT KEY, one with every limit at its lowest, and a
// global one with no column at the highest bounds.
func someQueues() []*Queue {
	lowest := newQueue(8)
	lowest.HasMaxSize, lowest.MaxSizeBytes = true, StreamMaxSizeMinBytes
	lowest.HasMaxSizePerTenant, lowest.MaxSizePerTenantBytes = true, StreamMaxSizeMinBytes
	lowest.MaxInflightPerTenant, lowest.AckWaitMicros, lowest.MaxDeliver, lowest.MaxDefer = ConsumerMaxInflightMin, ConsumerAckWaitMinMicros, ConsumerMaxDeliverMin, ConsumerMaxDeferMin
	lowest.RetryDelayMinMicros, lowest.RetryDelayMaxMicros = ConsumerRetryDelayMinMicros, ConsumerRetryDelayMinMicros
	lowest.HasDeadLetterMaxAge, lowest.DeadLetterMaxAge = true, DeadLetterMaxAgeMinMicros
	lowest.HasDeadLetterMaxSize, lowest.DeadLetterMaxSize = true, DeadLetterMaxSizeMinBytes
	lowest.HasDeadLetterMaxSizePerTenant, lowest.DeadLetterMaxSizePerTenant = true, DeadLetterMaxSizeMinBytes
	global := &Queue{
		ID: math.MaxUint64, HasMaxSize: true, MaxSizeBytes: math.MaxUint64,
		MaxInflight: ConsumerMaxInflightMax, AckWaitMicros: ConsumerAckWaitMaxMicros, MaxDeliver: ConsumerMaxDeliverMax, MaxDefer: ConsumerMaxDeferMax,
		RetryDelayMinMicros: ConsumerRetryDelayMaxMicros, RetryDelayMaxMicros: ConsumerRetryDelayMaxMicros,
	}
	highest := newQueue(9)
	highest.MaxInflightPerTenant = ConsumerMaxInflightPerTenantMax
	paused := newQueue(10)
	paused.Paused, paused.PausedAtMicros = true, 1_796_115_600_000_000
	return []*Queue{newQueue(7), lowest, global, highest, paused}
}

func TestAQueueDecodesToTheDefinitionThatWasEncoded(t *testing.T) {
	for _, q := range someQueues() {
		value, err := EncodeDescriptor(q)
		if err != nil {
			t.Fatalf("EncodeDescriptor(%+v): %v", q, err)
		}
		got, err := DecodeDescriptor(q.ID, value)
		if err != nil {
			t.Fatalf("DecodeDescriptor of %+v: %v", q, err)
		}
		if !reflect.DeepEqual(got, q) {
			t.Errorf("DecodeDescriptor(EncodeDescriptor(%+v)) = %+v", q, got)
		}
		if got.Object() != (NameTarget{Kind: KindQueue, ID: q.ID}) {
			t.Errorf("Object() = %v, want the queue %d", got.Object(), q.ID)
		}
	}
}

// invalidQueues are changes that make a Queue a definition that no build
// can use.
var invalidQueues = []struct {
	name   string
	change func(*Queue)
}{
	{"no object ID", func(q *Queue) { q.ID = 0 }},
	{"a max_size under 1 MiB", func(q *Queue) { q.HasMaxSize, q.MaxSizeBytes = true, StreamMaxSizeMinBytes-1 }},
	{"a max_size with no max_size", func(q *Queue) { q.MaxSizeBytes = StreamMaxSizeMinBytes }},
	{"a max_size_per_tenant under 1 MiB", func(q *Queue) { q.HasMaxSizePerTenant, q.MaxSizePerTenantBytes = true, 1 }},
	{"a max_size_per_tenant with no TENANT KEY", func(q *Queue) {
		q.Schema = EventSchema{}
		q.MaxInflightPerTenant, q.MaxInflight = 0, 16
		q.HasMaxSizePerTenant, q.MaxSizePerTenantBytes = true, StreamMaxSizeMinBytes
	}},
	{"a dead_letter_max_size_per_tenant under 1 MiB", func(q *Queue) {
		q.HasDeadLetterMaxSizePerTenant, q.DeadLetterMaxSizePerTenant = true, DeadLetterMaxSizeMinBytes-1
	}},
	{"a dead_letter_max_size_per_tenant with no dead_letter_max_size_per_tenant", func(q *Queue) { q.DeadLetterMaxSizePerTenant = DeadLetterMaxSizeMinBytes }},
	{"a dead_letter_max_size_per_tenant with no TENANT KEY", func(q *Queue) {
		q.Schema = EventSchema{}
		q.MaxInflightPerTenant, q.MaxInflight = 0, 16
		q.HasDeadLetterMaxSizePerTenant, q.DeadLetterMaxSizePerTenant = true, DeadLetterMaxSizeMinBytes
	}},
	{"a max_inflight with TENANT KEY", func(q *Queue) { q.MaxInflight = 16 }},
	{"no max_inflight_per_tenant with TENANT KEY", func(q *Queue) { q.MaxInflightPerTenant = 0 }},
	{"a max_inflight_per_tenant with no TENANT KEY", func(q *Queue) { q.Schema = EventSchema{}; q.MaxInflight = 16 }},
	{"no max_inflight with no TENANT KEY", func(q *Queue) { q.Schema = EventSchema{}; q.MaxInflightPerTenant = 0 }},
	{"a max_inflight_per_tenant over 1000", func(q *Queue) { q.MaxInflightPerTenant = ConsumerMaxInflightPerTenantMax + 1 }},
	{"a max_inflight over 10000", func(q *Queue) {
		q.Schema = EventSchema{}
		q.MaxInflightPerTenant, q.MaxInflight = 0, ConsumerMaxInflightMax+1
	}},
	{"an ack_wait over one hour", func(q *Queue) { q.AckWaitMicros = ConsumerAckWaitMaxMicros + 1 }},
	{"a max_deliver of 0", func(q *Queue) { q.MaxDeliver = 0 }},
	{"a max_defer of 0", func(q *Queue) { q.MaxDefer = 0 }},
	{"a max_defer over 1000", func(q *Queue) { q.MaxDefer = ConsumerMaxDeferMax + 1 }},
	{"a retry_delay_min over retry_delay_max", func(q *Queue) { q.RetryDelayMinMicros = q.RetryDelayMaxMicros + 1 }},
	{"a dead_letter_max_age with no dead_letter_max_age", func(q *Queue) { q.DeadLetterMaxAge = DeadLetterMaxAgeMinMicros }},
	{"a dead_letter_max_size under 1 MiB", func(q *Queue) { q.HasDeadLetterMaxSize, q.DeadLetterMaxSize = true, 1 }},
	{"events that break a rule", func(q *Queue) { q.Schema.Columns[1].Name = "_invoice_id" }},
	{"a paused time with no pause", func(q *Queue) { q.PausedAtMicros = 1 }},
}

func TestTheCatalogRefusesAQueueThatABuildCannotUse(t *testing.T) {
	for _, c := range invalidQueues {
		q := newQueue(5)
		c.change(q)
		if value, err := EncodeDescriptor(q); err == nil {
			t.Errorf("%s: EncodeDescriptor = %x, want an error", c.name, value)
		}
		if q.ID == 0 {
			// The ID is in the key, not in the value.
			continue
		}
		value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Queue{Queue: queueMessage(q)}})
		if got, err := DecodeDescriptor(5, value); err == nil {
			t.Errorf("%s: DecodeDescriptor = %+v, want an error", c.name, got)
		}
	}
}

func TestACloneOfAQueueChangesAlone(t *testing.T) {
	q := newQueue(7)
	want := newQueue(7)
	c := q.Clone()
	c.MaxDeliver = 999
	c.Schema.Columns[1].Name = "renamed"
	c.Schema.Checks[0].Name = "renamed"
	c.Schema.Links[0].Name = "renamed"
	if !reflect.DeepEqual(q, want) {
		t.Errorf("a change of the clone changed the queue to %+v, want %+v", q, want)
	}
}

// The events of a Stream or a Queue have at most ColumnsMax columns,
// EventChecksMax CHECK constraints, and EventLinksMax links: one more
// fails with INVALID_VALUE.
func TestTheDefinitionOfEventsHasItsLimits(t *testing.T) {
	wide := func(cols, checks, links int) EventSchema {
		var e EventSchema
		for i := range cols {
			e.MaxColumnID++
			e.Columns = append(e.Columns, Column{ID: e.MaxColumnID, Name: "c" + strconv.Itoa(i), Type: int64Type})
		}
		for i := range checks {
			e.MaxConstraintID++
			e.Checks = append(e.Checks, Check{ID: e.MaxConstraintID, Name: "k" + strconv.Itoa(i), Condition: Expression{SQL: "TRUE"}})
		}
		for i := range links {
			e.MaxLinkID++
			e.Links = append(e.Links, Link{ID: e.MaxLinkID, Name: "l" + strconv.Itoa(i), Columns: []ColumnID{1}, TargetTable: 30, TargetSchema: "public", TargetName: "t"})
		}
		return e
	}
	for _, c := range []struct {
		name                string
		cols, checks, links int
		fits                bool
	}{
		{"the most of each", ColumnsMax, EventChecksMax, EventLinksMax, true},
		{"one column more", ColumnsMax + 1, 0, 0, false},
		{"one CHECK more", 1, EventChecksMax + 1, 0, false},
		{"one link more", 1, 0, EventLinksMax + 1, false},
	} {
		q := &Queue{ID: 5, Schema: wide(c.cols, c.checks, c.links), MaxInflight: 1, AckWaitMicros: ConsumerAckWaitMinMicros, MaxDeliver: 1, MaxDefer: 1, RetryDelayMinMicros: ConsumerRetryDelayMinMicros, RetryDelayMaxMicros: ConsumerRetryDelayMinMicros}
		s := NewStream(6)
		s.Schema = q.Schema
		for _, d := range []Descriptor{q, s} {
			value, err := EncodeDescriptor(d)
			if err != nil {
				t.Fatalf("%s: EncodeDescriptor: %v", c.name, err)
			}
			err = CheckDefinition(d, "public.e", value)
			if de, ok := errors.AsType[*dberr.Error](err); c.fits != (err == nil) || !c.fits && (!ok || de.Reason() != reasons.InvalidValue) {
				t.Errorf("%s: CheckDefinition of the %s = %v, want fits = %t", c.name, d.Object().Kind, err, c.fits)
			}
		}
	}
}
