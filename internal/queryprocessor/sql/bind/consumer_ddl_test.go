package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// streamsCatalog is a catalog with the namespace public, the Stream jobs
// (ID 2) without TENANT KEY with the Consumer mail (ID 4), the Stream log
// (ID 3) without TENANT KEY, and the Stream orders (ID 6) with TENANT KEY.
type streamsCatalog struct {
	objects map[catalog.ObjectID]catalog.Descriptor
}

func newStreamsCatalog() streamsCatalog {
	jobs := catalog.NewStream(2)
	jobs.Consumers = []catalog.AttachedConsumer{{ID: 4, Namespace: catalog.PublicID, Schema: "public", Name: "mail"}}
	mail := &catalog.Consumer{
		ID:           4,
		Stream:       2,
		StreamSchema: "public",
		StreamName:   "jobs",
		Start:        catalog.StartEarliest{},
		DeliveryPolicy: catalog.DeliveryPolicy{
			MaxInflight: opt.Some[uint64](16), AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault,
			RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000,
			CompletedMaxAge: opt.Some(catalog.ConsumerCompletedMaxAgeDefaultMicros), CompletedMaxSize: opt.Some(catalog.CompletedMaxSizeDefaultBytes),
		},
	}
	orders := catalog.NewStream(6)
	orders.Schema = catalog.EventSchema{
		ColumnSchema: catalog.ColumnSchema{
			Columns:      []catalog.Column{{ID: 1, Name: "tn", Type: typestest.Tenant(types.Of(types.String))}},
			MaxColumnID:  1,
			TenantColumn: 1,
			TenantType:   typestest.TenantTypeID,
		},
	}
	return streamsCatalog{objects: map[catalog.ObjectID]catalog.Descriptor{2: jobs, 3: catalog.NewStream(3), 4: mail, 6: orders}}
}

func (c streamsCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	if ns != catalog.PublicID {
		return catalog.NameTarget{}, false, nil
	}
	id, ok := map[string]catalog.ObjectID{"jobs": 2, "log": 3, "mail": 4, "orders": 6}[name]
	if !ok {
		return catalog.NameTarget{}, false, nil
	}
	return c.objects[id].Object(), true, nil
}

func (c streamsCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	d, ok := c.objects[id]
	return d, ok, nil
}

// A CREATE CONSUMER without START AT and WITH starts at the latest event,
// and takes max_inflight of 16 on a Stream without TENANT KEY, and
// max_inflight_per_tenant of 16 on a Stream with it. The untyped form with
// the settings in (...) after the name of the Stream is no statement.
func TestABareConsumerTakesTheInflightOfItsStream(t *testing.T) {
	c := newStreamsCatalog()
	for _, x := range []struct {
		sql                    string
		maxInflight, perTenant opt.Val[uint64]
	}{
		{"CREATE CONSUMER c ON log", opt.Some[uint64](16), opt.None[uint64]()},
		{"CREATE CONSUMER c ON orders", opt.None[uint64](), opt.Some[uint64](16)},
	} {
		s, err := bindIn(t, x.sql, c, c)
		if err != nil {
			t.Fatalf("bind %q: %v", x.sql, err)
		}
		def := s.(*CreateConsumer).Def
		if def.Start != (catalog.StartLatest{}) || def.MaxInflight != x.maxInflight || def.MaxInflightPerTenant != x.perTenant {
			t.Errorf("bind %q = %+v, want LATEST, max_inflight %+v, and max_inflight_per_tenant %+v", x.sql, def, x.maxInflight, x.perTenant)
		}
	}
	for sql, want := range map[string]reasons.Error{
		"CREATE CONSUMER c ON log WITH (filter = '#')":                reasons.InvalidRequest,
		"CREATE CONSUMER c ON log WITH (start_at = 'EARLIEST')":       reasons.InvalidRequest,
		"CREATE CONSUMER c ON log WITH (max_inflight_per_tenant = 4)": reasons.InvalidRequest,
		"CREATE CONSUMER c ON orders WITH (max_inflight = 4)":         reasons.InvalidRequest,
	} {
		if _, err := bindIn(t, sql, c, c); reasonOf(err) != want {
			t.Errorf("bind %q: %v, want the reason %v", sql, err, want)
		}
	}
}

// CREATE CONSUMER takes the defaults for the settings that it does not
// write, and ALTER CONSUMER changes only the settings that it writes, and
// checks the retry delays of the result.
func TestTheDefinitionOfAConsumer(t *testing.T) {
	c := newStreamsCatalog()
	s, err := bindIn(t, "CREATE CONSUMER c ON log START AT TIMESTAMP '1970-01-01T00:00:02+00:00' WITH (dead_letter_max_size = NULL)", c, c)
	if err != nil {
		t.Fatal(err)
	}
	want := catalog.Consumer{
		Stream:       3,
		StreamSchema: "public",
		StreamName:   "log",
		Start:        catalog.StartTime{At: 2_000_000},
		DeliveryPolicy: catalog.DeliveryPolicy{
			MaxInflight: opt.Some[uint64](16), AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault,
			RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000,
			CompletedMaxAge: opt.Some(catalog.ConsumerCompletedMaxAgeDefaultMicros), CompletedMaxSize: opt.Some(catalog.CompletedMaxSizeDefaultBytes),
		},
	}
	if got := *s.(*CreateConsumer).Def; got != want {
		t.Errorf("CREATE CONSUMER binds to %+v, want %+v", got, want)
	}
	s, err = bindIn(t, "ALTER CONSUMER mail SET (retry_delay_max = '1 second', max_deliver = 3)", c, c)
	if err != nil {
		t.Fatal(err)
	}
	got := *s.(*AlterConsumer).Def
	old := *c.objects[4].(*catalog.Consumer)
	old.RetryDelayMax, old.MaxDeliver = 1_000_000, 3
	if got != old {
		t.Errorf("ALTER CONSUMER binds to %+v, want %+v", got, old)
	}
	if *c.objects[4].(*catalog.Consumer) == got {
		t.Error("ALTER CONSUMER changed the definition that it read")
	}
	_, err = bindIn(t, "ALTER CONSUMER mail SET (retry_delay_max = '999 milliseconds')", c, c)
	if reasonOf(err) != reasons.InvalidValue {
		t.Errorf("ALTER CONSUMER to a retry_delay_max under retry_delay_min: %v, want INVALID_VALUE", err)
	}
}

// IF NOT EXISTS of a used name binds to Nothing without a look at the
// Stream and the settings, and IF EXISTS of a missing Consumer binds to
// Nothing. DROP STREAM keeps CASCADE for the Consumers of the Stream.
func TestConsumerDDLWithIf(t *testing.T) {
	c := newStreamsCatalog()
	for sql, want := range map[string]reasons.Error{
		"CREATE CONSUMER IF NOT EXISTS mail ON nope WITH (ack_wait = '1 nanosecond')": {},
		"CREATE CONSUMER IF NOT EXISTS log ON jobs":                                   {},
		"DROP CONSUMER IF EXISTS nope":                                                {},
		"DROP CONSUMER IF EXISTS log":                                                 {},
		"CREATE CONSUMER mail ON log":                                                 reasons.ObjectAlreadyExists,
		"DROP CONSUMER log":                                                           reasons.ObjectNotFound,
	} {
		s, err := bindIn(t, sql, c, c)
		if got := reasonOf(err); got != want {
			t.Errorf("bind %q: %v, want the reason %v", sql, err, want)
		}
		if _, nothing := s.(*Nothing); err == nil && !nothing {
			t.Errorf("bind %q = %#v, want Nothing", sql, s)
		}
	}
	for sql, cascade := range map[string]bool{"DROP STREAM jobs": false, "DROP STREAM jobs CASCADE": true} {
		s, err := bindIn(t, sql, c, c)
		if err != nil {
			t.Fatal(err)
		}
		if d := s.(*DropStream); d.Cascade != cascade || d.Full != "public.jobs" || d.ID != 2 {
			t.Errorf("bind %q = %+v, want CASCADE %t", sql, d, cascade)
		}
	}
}

func TestConsumerParentheslessSet(t *testing.T) {
	c := newStreamsCatalog()
	s, err := bindIn(t, "CREATE CONSUMER c ON orders SET max_delivering_per_tenant = 8, dead_letter_max_bytes_per_tenant = 2MiB, completed_max_bytes = 4MiB, ack_wait = 1m", c, c)
	if err != nil {
		t.Fatalf("CREATE CONSUMER SET: %v", err)
	}
	d := s.(*CreateConsumer).Def
	if d.MaxInflightPerTenant != opt.Some[uint64](8) || d.DeadLetterMaxSizePerTenant != opt.Some[uint64](2<<20) || d.CompletedMaxSize != opt.Some[uint64](4<<20) || d.AckWait != 60_000_000 {
		t.Fatalf("unexpected consumer def: %+v", d)
	}
	s, err = bindIn(t, "ALTER CONSUMER mail SET max_delivering = 4, retry_delay_max = 10s", c, c)
	if err != nil {
		t.Fatalf("ALTER CONSUMER SET: %v", err)
	}
	alt := s.(*AlterConsumer).Def
	if alt.MaxInflight != opt.Some[uint64](4) || alt.RetryDelayMax != 10_000_000 {
		t.Fatalf("unexpected altered consumer def: %+v", alt)
	}
}
