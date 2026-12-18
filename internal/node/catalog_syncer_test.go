package node

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// openLead opens a node on a new directory, and returns it with its
// Processor, which leads.
func openLead(t *testing.T) (*Node, *queryprocessor.Processor) {
	t.Helper()
	h, _, codes := testHalter()
	n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: filepath.Join(t.TempDir(), "data"), Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("Close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("Lead: %v", err)
	}
	return n, lead
}

// runSQL runs the statements sql in one batch through lead.
func runSQL(t *testing.T, lead *queryprocessor.Processor, sql ...string) error {
	t.Helper()
	steps := make([]queryprocessor.Step, len(sql))
	for i, s := range sql {
		steps[i] = queryprocessor.Step{SQL: s}
	}
	_, err := executeTx(lead, t.Context(), tenant.Key{}, steps, nil, nil)
	return err
}

// reasonOf returns the reason of err, or the empty reason.
func reasonOf(err error) reasons.Error {
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return e.Reason()
	}
	return reasons.Error{}
}

// A link that a CREATE TABLE adds to the definition of its target is a rule
// on the rows of the target. The sync of the definition to a Data Shard is
// no conflict of the transactions that used the target, so the commit of a
// transaction that removed a row of the target before the link existed
// conflicts on the definition of the target, and its next run meets the
// row that points to the row. Without the conflict, the commit would leave
// the row of the link pointing to no row.
func TestANewLinkMakesTheCommitOfARemovalOfItsTargetConflict(t *testing.T) {
	_, lead := openLead(t)
	if err := runSQL(t, lead, "CREATE TABLE a (id INT64, PRIMARY KEY (id))"); err != nil {
		t.Fatal(err)
	}
	if err := runSQL(t, lead, "INSERT INTO a (id) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	err := lead.Transaction(t.Context(), queryprocessor.Begin{}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "DELETE FROM a WHERE id = 1"}); err != nil {
			return queryprocessor.Rollback, err
		}
		if err := runSQL(t, lead, "CREATE TABLE b (id INT64, a INT64, PRIMARY KEY (id), LINK a_link (a) TO a ENFORCED, INDEX (a))"); err != nil {
			return queryprocessor.Rollback, err
		}
		if err := runSQL(t, lead, "INSERT INTO b (id, a) VALUES (1, 1)"); err != nil {
			return queryprocessor.Rollback, err
		}
		return queryprocessor.Commit, nil
	})
	if got := reasonOf(err); got != reasons.TxConflict {
		t.Fatalf("the commit of the delete after the link = %v, want TX_CONFLICT", err)
	}
	if got := reasonOf(runSQL(t, lead, "DELETE FROM a WHERE id = 1")); got != reasons.DependentsExist {
		t.Errorf("the next run of the delete = %v, want DEPENDENTS_EXIST", got)
	}
}

// A TRUNCATE TABLE checks the links that point to its table in the
// definition at its snapshot. A link that a CREATE TABLE adds after that
// snapshot, with a row that points to a row of the table, makes the commit
// of the truncation conflict, also after the transaction truncated the
// tables of the links that it checked, and its next run fails with
// DEPENDENTS_EXIST. Without the conflict, the commit would leave the row of
// the link pointing to no row.
func TestANewLinkMakesTheCommitOfATruncationConflict(t *testing.T) {
	for _, c := range []struct {
		name  string
		setup []string
		stmts []string
	}{
		{"TRUNCATE TABLE", nil, []string{"TRUNCATE TABLE a"}},
		{"TRUNCATE TABLE after the tables of its links", []string{"CREATE TABLE c (id INT64, a INT64, PRIMARY KEY (id), LINK a_link (a) TO a ENFORCED, INDEX (a))"}, []string{"TRUNCATE TABLE c", "TRUNCATE TABLE a"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, lead := openLead(t)
			if err := runSQL(t, lead, append([]string{"CREATE TABLE a (id INT64, PRIMARY KEY (id))"}, c.setup...)...); err != nil {
				t.Fatal(err)
			}
			if err := runSQL(t, lead, "INSERT INTO a (id) VALUES (1)"); err != nil {
				t.Fatal(err)
			}
			err := lead.Transaction(t.Context(), queryprocessor.Begin{}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
				for _, s := range c.stmts {
					if _, err := it.Execute(queryprocessor.Step{SQL: s}); err != nil {
						return queryprocessor.Rollback, err
					}
				}
				if err := linkTo(t, lead); err != nil {
					return queryprocessor.Rollback, err
				}
				return queryprocessor.Commit, nil
			})
			if got := reasonOf(err); got != reasons.TxConflict {
				t.Errorf("the commit of the truncation after the new link = %v, want TX_CONFLICT", err)
			}
			if got := reasonOf(runSQL(t, lead, c.stmts...)); got != reasons.DependentsExist {
				t.Errorf("the next run of the truncation = %v, want DEPENDENTS_EXIST", got)
			}
			checkLinked(t, lead)
		})
	}
}

// A batch that truncates a table whose link a CREATE TABLE adds between its
// statements and its commit conflicts, runs again, and fails with
// DEPENDENTS_EXIST, as its run after the link does.
func TestABatchThatTruncatesATableOfANewLinkRunsAgain(t *testing.T) {
	_, lead := openLead(t)
	if err := runSQL(t, lead, "CREATE TABLE a (id INT64, PRIMARY KEY (id))"); err != nil {
		t.Fatal(err)
	}
	if err := runSQL(t, lead, "INSERT INTO a (id) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	runs := 0
	_, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "TRUNCATE TABLE a"}}, func([]exec.Result) error {
		runs++
		if runs == 1 {
			return linkTo(t, lead)
		}
		return nil
	}, nil)
	if got := reasonOf(err); got != reasons.DependentsExist || runs != 1 {
		t.Errorf("the batch = %v after %d runs to its commit, want DEPENDENTS_EXIST in the run after the first", err, runs)
	}
	checkLinked(t, lead)
}

// linkTo creates the table b with a link to a, and a row of b that points to
// the row 1 of a.
func linkTo(t *testing.T, lead *queryprocessor.Processor) error {
	t.Helper()
	if err := runSQL(t, lead, "CREATE TABLE b (id INT64, a INT64, PRIMARY KEY (id), LINK a_link (a) TO a ENFORCED, INDEX (a))"); err != nil {
		return err
	}
	return runSQL(t, lead, "INSERT INTO b (id, a) VALUES (1, 1)")
}

// checkLinked fails the test when the row of b does not point to a row of a.
func checkLinked(t *testing.T, lead *queryprocessor.Processor) {
	t.Helper()
	res, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "SELECT id FROM a"}, {SQL: "SELECT id FROM b"}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res[0].Rows) != 1 || len(res[1].Rows) != 1 {
		t.Errorf("a has %d rows and b has %d, want the row 1 of a, which the row of b points to", len(res[0].Rows), len(res[1].Rows))
	}
}

// A change of the definition of a table that adds no rule on the rows, such
// as the removal of a link that pointed to it, is no conflict: the commit of
// a transaction that wrote rows of the table with the definition before
// builds its writes again with the new definition, and commits.
func TestAChangeOfADefinitionWithNoNewRuleDoesNotConflict(t *testing.T) {
	_, lead := openLead(t)
	if err := runSQL(t, lead, "CREATE TABLE a (id INT64, PRIMARY KEY (id))", "CREATE TABLE b (id INT64, a INT64, PRIMARY KEY (id), LINK a_link (a) TO a ENFORCED, INDEX (a))"); err != nil {
		t.Fatal(err)
	}
	if err := runSQL(t, lead, "INSERT INTO a (id) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	err := lead.Transaction(t.Context(), queryprocessor.Begin{}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "INSERT INTO a (id) VALUES (2)"}); err != nil {
			return queryprocessor.Rollback, err
		}
		if err := runSQL(t, lead, "DROP TABLE b"); err != nil {
			return queryprocessor.Rollback, err
		}
		if err := runSQL(t, lead, "INSERT INTO a (id) VALUES (3)"); err != nil {
			return queryprocessor.Rollback, err
		}
		return queryprocessor.Commit, nil
	})
	if err != nil {
		t.Fatalf("the commit of the insert after the drop of the link: %v", err)
	}
	res, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "SELECT id FROM a ORDER BY id"}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for _, row := range res[0].Rows {
		ids = append(ids, row[0].AsInt64())
	}
	if !slices.Equal(ids, []int64{1, 2, 3}) {
		t.Errorf("the rows of a are %v, want [1 2 3]", ids)
	}
}

// A Data Shard that catches up by the difference of two catalogs deletes
// the keys that a change of a definition of a table took away, as the
// entries of the DDL delete them: the same spans as catalog.DroppedSpans.
// The put of the definition of a table is no write of the entry of the
// sync, and the put of another definition is. The table is SHARED, so the
// drop of its last index also takes away its row IDs.
func TestTheSyncOfAChangedTableDeletesWhatTheChangeTookAway(t *testing.T) {
	old := catalog.NewTable(9)
	old.Shared = true
	for _, c := range []catalog.Column{{Name: "id", Type: types.Of(types.Int64)}, {Name: "name", Type: types.Of(types.String)}} {
		if _, err := old.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := old.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := old.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	def := old.Clone()
	def.Indexes = nil
	encode := func(d catalog.Descriptor) []byte {
		v, err := catalog.EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	got, err := changedTableSpans(catalog.DescriptorKey(9), encode(old), encode(def))
	if err != nil {
		t.Fatal(err)
	}
	spans, err := catalog.DroppedSpans(old, def)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(spans) || len(spans) != 3 {
		t.Fatalf("the sync deletes %v, want the %d spans %v", got, len(spans), spans)
	}
	for i, m := range got {
		r := m.(logentry.TableDeleteRange)
		if !bytes.Equal(r.Lower, spans[i].Start) || !bytes.Equal(r.Upper, spans[i].End) {
			t.Errorf("the range %d is [%x, %x), want [%x, %x)", i, r.Lower, r.Upper, spans[i].Start, spans[i].End)
		}
	}
	if more, err := changedTableSpans(catalog.NameKey(catalog.PublicID, "t"), []byte{1}, []byte{2}); err != nil || more != nil {
		t.Errorf("the sync of a name deletes %v, %v, want nothing", more, err)
	}
	for _, c := range []struct {
		name string
		put  logentry.TablePut
		def  bool
	}{
		{"the definition of a table", logentry.TablePut{Key: catalog.DescriptorKey(9), Value: encode(def)}, true},
		{"the definition of a stream", logentry.TablePut{Key: catalog.DescriptorKey(10), Value: encode(catalog.NewStream(10))}, true},
		{"the definition of a consumer", logentry.TablePut{Key: catalog.DescriptorKey(11), Value: encode(testConsumer(11, 10))}, true},
		{"the definition of a nominal type", logentry.TablePut{Key: catalog.DescriptorKey(12), Value: encode(&catalog.NominalType{ID: 12, Base: types.Of(types.Int64)})}, true},
		{"the definition of a namespace", logentry.TablePut{Key: catalog.DescriptorKey(catalog.PublicID), Value: encode(&catalog.Namespace{ID: catalog.PublicID})}, false},
		{"a name", logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "t"), Value: []byte{1}}, false},
	} {
		if got, err := isDefinition(c.put); err != nil || got != c.def {
			t.Errorf("%s: isDefinition = %v, %v, want %v", c.name, got, err, c.def)
		}
	}
}

// testConsumer returns the definition of the Consumer id of the Stream
// stream with the default settings.
func testConsumer(id, stream catalog.ObjectID) *catalog.Consumer {
	return &catalog.Consumer{
		ID: id, Stream: stream, StreamSchema: "public", StreamName: "s", StartAt: catalog.StartLatest,
		DeliveryPolicy: catalog.DeliveryPolicy{
			AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000,
		},
		TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)},
	}
}

// TestDropMutations checks that the deletion of the definition of a
// Consumer deletes the keys of its state on a Data Shard, that of a Queue
// the keys of its Stream and of its state, that of a Schedule also the
// state of its automatic firing, and that of a namespace nothing more.
func TestDropMutations(t *testing.T) {
	got := dropMutations(testConsumer(11, 10))
	span := consumerkey.ConsumerStateGroupSpan(11)
	if len(got) != 1 {
		t.Fatalf("the drop of a consumer gives %v, want one range", got)
	}
	if r, ok := got[0].(logentry.TableDeleteRange); !ok || !bytes.Equal(r.Lower, span.Start) || !bytes.Equal(r.Upper, span.End) {
		t.Errorf("the drop of a consumer gives %v, want the range [%x, %x)", got[0], span.Start, span.End)
	}
	q := dropMutations(&catalog.Queue{ID: 12})
	want := append(streamDropMutations(12), logentry.TableDeleteRange{Lower: consumerkey.ConsumerStateGroupSpan(12).Start, Upper: consumerkey.ConsumerStateGroupSpan(12).End})
	if !reflect.DeepEqual(q, want) {
		t.Errorf("the drop of a queue gives %v, want the drop of its Stream and of its state %v", q, want)
	}
	sc := dropMutations(&catalog.Schedule{ID: 13})
	want = append(streamDropMutations(13), logentry.TableDeleteRange{Lower: consumerkey.ConsumerStateGroupSpan(13).Start, Upper: consumerkey.ConsumerStateGroupSpan(13).End},
		logentry.TableDelete{Key: streamkey.ScheduleStateKey(13)})
	if !reflect.DeepEqual(sc, want) {
		t.Errorf("the drop of a schedule gives %v, want the drop of its Stream, of its state, and of the state of its firing %v", sc, want)
	}
	if got := dropMutations(&catalog.Namespace{ID: 5}); got != nil {
		t.Errorf("the drop of a namespace gives %v, want nothing", got)
	}
}

// The definitions that an entry puts not paused are those of the Consumers
// and the Queues whose definitions are not paused, and of each Schedule,
// whose PAUSE SCHEDULE holds no delivery: not one that is paused, not the
// definition of another object, and not another key.
func TestTheUnpausedDeliveriesAreTheConsumersAndQueuesNotPaused(t *testing.T) {
	put := func(d catalog.Descriptor) logentry.Mutation {
		value, err := catalog.EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: catalog.DescriptorKey(d.Object().ID), Value: value}
	}
	stream := testStream()
	stream.ID = 1
	consumer := func(id catalog.ObjectID, paused bool) *catalog.Consumer {
		c := consumerDef()
		c.ID, c.Stream, c.StreamSchema, c.StreamName = id, stream.ID, catalog.PublicName, "jobs"
		if paused {
			c.Paused, c.PausedAtMicros = true, 1
		}
		return &c
	}
	queue := func(id catalog.ObjectID, paused bool) *catalog.Queue {
		q := testQueueDef()
		q.ID = id
		if paused {
			q.Paused, q.PausedAtMicros = true, 1
		}
		return &q
	}
	schedule := pausedScheduleDef()
	schedule.ID = 7
	got, schedules, err := unpausedDeliveries([]logentry.Mutation{
		put(stream), put(consumer(2, false)), put(consumer(3, true)), put(queue(4, false)), put(queue(5, true)), put(&schedule),
		logentry.TablePut{Key: catalog.IDCounterKey(), Value: []byte{1}},
		logentry.TableDelete{Key: catalog.DescriptorKey(6)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := []ids.ObjectID{2, 4, 7}; !slices.Equal(got, want) || !schedules {
		t.Fatalf("unpausedDeliveries = %v, a schedule %v, want %v and a schedule", got, schedules, want)
	}
	if _, schedules, err := unpausedDeliveries([]logentry.Mutation{put(stream), put(queue(4, false))}); err != nil || schedules {
		t.Fatalf("unpausedDeliveries with no schedule says a schedule: %v, %v", schedules, err)
	}
}
