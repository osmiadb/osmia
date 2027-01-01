package exec

import (
	"errors"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// namedEmits is a Txn that keeps the events that the statements emit, with
// their schedules. An event whose name is in taken has a conflict: Emit
// ignores it when its schedule ignores the conflict, and fails otherwise.
// Emit fails, as the commit does, for a schedule that ignores a conflict of
// an event without a name.
type namedEmits struct {
	*pageTestTxn
	taken map[string]bool
	got   []namedEmit
}

func (*namedEmits) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (*namedEmits) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

// namedEmit is an event that namedEmits got, with its schedule.
type namedEmit struct {
	event    logentry.StreamEvent
	schedule commitrequest.Schedule
}

func (n *namedEmits) Emit(_ catalog.ObjectID, _ catalog.ObjectKind, _ string, _ dberr.Ident, e logentry.StreamEvent, sch commitrequest.Schedule, _ int) (txn.Emitted, error) {
	if sch.NameConflict != commitrequest.NameConflictFail && !e.HasName {
		return txn.Emitted{}, errors.New("an event that ignores a conflict of names and has no name")
	}
	n.got = append(n.got, namedEmit{event: e, schedule: sch})
	if e.HasName && n.taken[e.Name.Raw()] {
		if sch.NameConflict == commitrequest.NameConflictIgnore {
			return txn.Emitted{Ignored: true}, nil
		}
		return txn.Emitted{}, dberr.New(reasons.NamedEventExists, "the name is taken")
	}
	return txn.Emitted{}, nil
}

// String describes an event that an EMIT gives: its name, or "-" for an
// event without a name, and "ignore" when its schedule ignores a conflict.
func (e namedEmit) String() string {
	name := "-"
	if e.event.HasName {
		name = e.event.Name.Raw()
	}
	if e.schedule.NameConflict == commitrequest.NameConflictIgnore {
		return name + " ignore"
	}
	return name
}

// A NULL name of an EMIT, from NAMED NULL, a parameter, or a row of
// EMIT ... FROM, gives an event without a name, and ON CONFLICT does nothing
// for it: the event is emitted, and its schedule does not ignore a
// conflict. An event of the same statement that has a name keeps ON
// CONFLICT, so it is not emitted when its name is taken and the statement
// ignores the conflict. An empty name fails with INVALID_VALUE, also with
// ON CONFLICT IGNORE.
func TestANullNameIgnoresNoConflict(t *testing.T) {
	rows := func(rs ...[2]types.Value) types.Value {
		var elems []types.Value
		for _, r := range rs {
			elems = append(elems, types.StructValue([]types.Value{r[0], r[1]}))
		}
		return types.ArrayValue(elems)
	}
	row := func(k int64, name types.Value) [2]types.Value { return [2]types.Value{types.Int64Value(k), name} }
	const after = " VISIBLE AFTER 1h"
	for _, kind := range []catalog.ObjectKind{catalog.KindStream, catalog.KindQueue} {
		for _, c := range []struct {
			sql    string
			params []types.Value
			count  uint64
			want   []string
			reason reasons.Error
		}{
			{sql: "EMIT INTO ev (k) VALUES (1)" + after + " NAMED NULL ON CONFLICT IGNORE", count: 1, want: []string{"-"}},
			{sql: "EMIT INTO ev (k) VALUES (1) VISIBLE AT NOW() + 1h NAMED NULL ON CONFLICT IGNORE", count: 1, want: []string{"-"}},
			{sql: "EMIT INTO ev (k) VALUES (1)" + after + " NAMED $p1 ON CONFLICT IGNORE", params: []types.Value{types.Null()}, count: 1, want: []string{"-"}},
			{sql: "EMIT INTO ev (k) VALUES (1)" + after + " NAMED NULL ON CONFLICT IGNORE RETURNING _event_id, _name", count: 1, want: []string{"-"}},
			{sql: "EMIT INTO ev (k) VALUES (1), (2)" + after + " NAMED NULL ON CONFLICT IGNORE", count: 2, want: []string{"-", "-"}},
			{sql: "EMIT INTO ev (k) VALUES (1)" + after + " NAMED NULL ON CONFLICT REJECT", count: 1, want: []string{"-"}},
			{sql: "EMIT INTO ev (k) VALUES (1)" + after + " NAMED 'taken' ON CONFLICT IGNORE", count: 0, want: []string{"taken ignore"}},
			{sql: "EMIT INTO ev (k) VALUES (1)" + after + " NAMED 'free' ON CONFLICT IGNORE", count: 1, want: []string{"free ignore"}},
			{sql: "EMIT INTO ev (k) VALUES (1)" + after + " NAMED 'taken' ON CONFLICT REJECT", want: []string{"taken"}, reason: reasons.NamedEventExists},
			{
				sql:    "EMIT INTO ev (k) VALUES (u.k)" + after + " NAMED u.n ON CONFLICT IGNORE FROM unnest($p1) AS u(k INT64, n Nullable(STRING))",
				params: []types.Value{rows(row(1, types.Null()), row(2, types.StringValue("taken")), row(3, types.StringValue("free")), row(4, types.Null()))},
				count:  3, want: []string{"-", "taken ignore", "free ignore", "-"},
			},
			{sql: "EMIT INTO ev (k) VALUES (1)" + after + " NAMED '' ON CONFLICT IGNORE", reason: reasons.InvalidValue},
			{sql: "EMIT INTO ev (k) VALUES (1)" + after + " NAMED $p1 ON CONFLICT IGNORE", params: []types.Value{types.StringValue("")}, reason: reasons.InvalidValue},
		} {
			tx := &namedEmits{pageTestTxn: newPageTestTxn(newEventsCatalog(t, kind)), taken: map[string]bool{"taken": true}}
			res, err := Execute(tx, newMemAcct(t, nil), planSQL(t, tx.pageTestTxn, c.sql, nil, false), bind.Values(c.params...), &pageTestLeader{})
			what := fmt.Sprintf("%s: %s", kind, c.sql)
			if c.reason != (reasons.Error{}) {
				if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != c.reason {
					t.Errorf("%s = %v, want %s", what, err, c.reason.Reason())
				}
			} else if err != nil || res.ChangedCount != opt.Some(c.count) {
				t.Errorf("%s = %+v, %v, want changed_count %d", what, res, err, c.count)
			}
			var got []string
			for _, e := range tx.got {
				got = append(got, e.String())
				if e.schedule.Kind == commitrequest.ScheduleNone {
					t.Errorf("%s: the event %s has no schedule", what, e)
				}
			}
			if fmt.Sprint(got) != fmt.Sprint(c.want) {
				t.Errorf("%s: emits %v, want %v", what, got, c.want)
			}
		}
	}
}
