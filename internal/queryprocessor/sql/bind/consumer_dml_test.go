package bind

import (
	"strconv"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// bindSettleSQL binds sql on a catalog with the Stream ev and the table t.
func bindSettleSQL(t *testing.T, sql string) (Bound, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	c := streamAndTable{s: catalog.NewStream(40), t: items(t)}
	return Bind(p, Catalog{Uses: c, Reads: c}, Request{})
}

// ACK, NAK, and TERM bind their receipt and REASON as STRING, and DELAY as
// INTERVAL. NULL binds in each place, and the statement checks it when it
// runs. A subquery of an expression is a subquery of the statement.
func TestSettleBindsItsParts(t *testing.T) {
	for _, c := range []struct {
		sql           string
		params        []types.Type
		action        statements.Kind
		delay, reason bool
		subqueries    int
	}{
		{sql: "ACK 'r'", action: statements.Ack},
		{sql: "ACK $p1", params: []types.Type{types.Of(types.String)}, action: statements.Ack},
		{sql: "ACK NULL", action: statements.Ack},
		{sql: "ACK (SELECT 'r')", action: statements.Ack, subqueries: 1},
		{sql: "NAK 'r'", action: statements.Nak},
		{sql: "NAK 'r' DELAY INTERVAL '10 minutes'", action: statements.Nak, delay: true},
		{sql: "NAK 'r' DELAY $p1 REASON $p2", params: []types.Type{types.Of(types.Interval), types.Of(types.String)}, action: statements.Nak, delay: true, reason: true},
		{sql: "NAK 'r' DELAY NULL REASON NULL", action: statements.Nak, delay: true, reason: true},
		{sql: "TERM 'r' REASON 'invalid order'", action: statements.Term, reason: true},
		{sql: "TERM 'r' REASON 'a' || 'b'", action: statements.Term, reason: true},
	} {
		b, err := bindSettleSQL(t, c.sql)
		if err != nil {
			t.Errorf("%s: %v", c.sql, err)
			continue
		}
		s, ok := b.Statement.(*Settle)
		switch {
		case !ok:
			t.Errorf("%s bound to %T, want *Settle", c.sql, b.Statement)
		case s.Action != c.action || s.Receipt == nil || (s.Delay != nil) != c.delay || (s.Reason != nil) != c.reason || len(s.Subqueries) != c.subqueries:
			t.Errorf("%s bound to the action %s, the receipt %v, the delay %v, the reason %v, and %d subqueries", c.sql, s.Action, s.Receipt, s.Delay, s.Reason, len(s.Subqueries))
		}
		if len(b.Params) != len(c.params) {
			t.Errorf("%s inferred %d params, want %d", c.sql, len(b.Params), len(c.params))
			continue
		}
		for i, want := range c.params {
			if !b.Params[i].Type.NonNull().Equal(want) {
				t.Errorf("%s param %d inferred %s, want base %s", c.sql, i, b.Params[i].Type, want)
			}
		}
	}
}

// A receipt or a REASON of another type than STRING, and a DELAY of another
// type than INTERVAL, fail with TYPE_MISMATCH at the offset of the
// expression.
func TestSettleRefusesAPartOfAnotherType(t *testing.T) {
	for _, c := range []struct {
		sql    string
		offset int
	}{
		{sql: "ACK 1", offset: 4},
		{sql: "ACK CAST($p1 AS BYTES)", offset: 4},
		{sql: "NAK X'00'", offset: 4},
		{sql: "NAK 'r' DELAY 5", offset: 14},
		{sql: "NAK 'r' DELAY '10 minutes'", offset: 14},
		{sql: "NAK 'r' DELAY CAST($p1 AS INT64)", offset: 14},
		{sql: "NAK 'r' REASON 1", offset: 15},
		{sql: "NAK 'r' DELAY INTERVAL '1 second' REASON TRUE", offset: 41},
		{sql: "TERM 'r' REASON X'00'", offset: 16},
		{sql: "TERM CAST(1 AS INT64) REASON 'x'", offset: 5},
	} {
		_, err := bindSettleSQL(t, c.sql)
		want := failure{reason: reasons.TypeMismatch, offset: strconv.Itoa(c.offset)}
		if got := failureOf(t, err); got != want {
			t.Errorf("%s: %v, want TYPE_MISMATCH at %d", c.sql, err, c.offset)
		}
	}
}

// SEEK binds the Consumer of a 'LIMITS' Stream, and refuses a Consumer of a
// 'WORKQUEUE' Stream with INVALID_REQUEST and a missing Consumer with
// OBJECT_NOT_FOUND. TIMESTAMP takes TIMESTAMP, and SEQ takes UINT64 or
// INT64, with a parameter of UINT64. Another type fails with TYPE_MISMATCH,
// and NULL waits for the run of the statement.
func TestSeekBindsItsConsumerAndItsPlace(t *testing.T) {
	c := newStreamsCatalog()
	c.objects[5] = &catalog.Consumer{ID: 5, Stream: 3, StreamSchema: "public", StreamName: "log", Filter: "#"}
	names := map[string]catalog.ObjectID{"jobs": 2, "log": 3, "mail": 4, "audit": 5}
	reader := namedCatalog{c, names}
	for sql, want := range map[string]struct {
		reason reasons.Error
		to     syntax.SeekTo
		// value is the kind of the type of the value, 0 for NULL, when has
		// is true.
		has   bool
		value types.Kind
	}{
		"SEEK CONSUMER audit TO EARLIEST":                         {to: syntax.SeekEarliest},
		"SEEK CONSUMER audit TO LATEST":                           {to: syntax.SeekLatest},
		"SEEK CONSUMER audit TO TIMESTAMP $p1":                    {to: syntax.SeekTimestamp, has: true, value: types.Timestamp},
		"SEEK CONSUMER audit TO TIMESTAMP '2026-01-01T00:00:00Z'": {to: syntax.SeekTimestamp, has: true, value: types.Timestamp},
		"SEEK CONSUMER audit TO SEQ 12345":                        {to: syntax.SeekSeq, has: true, value: types.Uint64},
		"SEEK CONSUMER audit TO SEQ $p1":                          {to: syntax.SeekSeq, has: true, value: types.Uint64},
		"SEEK CONSUMER audit TO SEQ CAST($p1 AS INT64)":           {to: syntax.SeekSeq, has: true, value: types.Int64},
		"SEEK CONSUMER audit TO SEQ NULL":                         {to: syntax.SeekSeq, has: true},
		"SEEK CONSUMER audit TO SEQ 'x'":                          {reason: reasons.TypeMismatch},
		"SEEK CONSUMER audit TO TIMESTAMP 1":                      {reason: reasons.TypeMismatch},
		"SEEK CONSUMER audit TO TIMESTAMP CAST($p1 AS STRING)":    {reason: reasons.TypeMismatch},
		"SEEK CONSUMER mail TO EARLIEST":                          {reason: reasons.InvalidRequest},
		"SEEK CONSUMER nothing TO EARLIEST":                       {reason: reasons.ObjectNotFound},
	} {
		s, err := bindIn(t, sql, reader, reader)
		if got := reasonOf(err); got != want.reason {
			t.Errorf("bind %q: %v, want the reason %v", sql, err, want.reason)
			continue
		}
		if err != nil {
			continue
		}
		seek := s.(*SeekConsumer)
		if seek.Consumer.ID != 5 || seek.To != want.to || (seek.Value != nil) != want.has || (seek.Value != nil && seek.Value.typ.Kind() != want.value) {
			t.Errorf("bind %q: %+v, want the Consumer 5 to %d with a value of %v", sql, seek, want.to, want.value)
		}
	}
}

// namedCatalog is the catalog c with the names names in the namespace
// public.
type namedCatalog struct {
	streamsCatalog
	names map[string]catalog.ObjectID
}

func (c namedCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns != catalog.PublicID {
		return c.streamsCatalog.Name(ns, name)
	}
	id, ok := c.names[name]
	if !ok {
		return catalog.NameTarget{}, false, nil
	}
	return c.objects[id].Object(), true, nil
}
