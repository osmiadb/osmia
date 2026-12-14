package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// streamsCatalog is a catalog with the namespace public, the 'WORKQUEUE'
// Stream jobs (ID 2) with the Consumer mail (ID 4) of the filter email.#,
// and the 'LIMITS' Stream log (ID 3).
type streamsCatalog struct{ objects map[catalog.ObjectID]catalog.Descriptor }

func newStreamsCatalog() streamsCatalog {
	jobs := catalog.NewStream(2)
	jobs.Retention = catalog.RetentionWorkQueue
	jobs.Consumers = []catalog.AttachedConsumer{{ID: 4, Namespace: catalog.PublicID, Schema: "public", Name: "mail", Filter: "email.#"}}
	mail := &catalog.Consumer{
		ID: 4, Stream: 2, StreamSchema: "public", StreamName: "jobs", Filter: "email.#", StartAt: catalog.StartEarliest,
		MaxInflightPerTenant: 16, AckWaitMicros: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 300_000_000,
	}
	return streamsCatalog{objects: map[catalog.ObjectID]catalog.Descriptor{2: jobs, 3: catalog.NewStream(3), 4: mail}}
}

func (c streamsCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	if ns != catalog.PublicID {
		return catalog.NameTarget{}, false, nil
	}
	id, ok := map[string]catalog.ObjectID{"jobs": 2, "log": 3, "mail": 4}[name]
	if !ok {
		return catalog.NameTarget{}, false, nil
	}
	return c.objects[id].Object(), true, nil
}

func (c streamsCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	d, ok := c.objects[id]
	return d, ok, nil
}

// On a 'WORKQUEUE' Stream, a filter that overlaps the filter of another
// Consumer fails with INVALID_REQUEST: the request names a Consumer that
// the Stream cannot have, and no value of the setting alone is wrong. Its
// Consumers start at the first event that it keeps.
func TestAnOverlappingFilterOnAWorkQueueStreamIsAnInvalidRequest(t *testing.T) {
	c := newStreamsCatalog()
	for sql, want := range map[string]reasons.Error{
		"CREATE CONSUMER c ON jobs (filter = 'email.send')": reasons.InvalidRequest,
		"CREATE CONSUMER c ON jobs":                         reasons.InvalidRequest,
		"CREATE CONSUMER c ON jobs (filter = '*')":          reasons.InvalidRequest,
		"CREATE CONSUMER c ON jobs (filter = 'sms.#')":      {},
		"CREATE CONSUMER c ON log (filter = 'email.send')":  {},
	} {
		s, err := bindIn(t, sql, c, c)
		if got := reasonOf(err); got != want {
			t.Errorf("bind %q: %v, want the reason %v", sql, err, want)
			continue
		}
		if err != nil {
			continue
		}
		cc := s.(*CreateConsumer)
		wantStart := catalog.StartLatest
		if cc.Def.Stream == 2 {
			wantStart = catalog.StartEarliest
		}
		if cc.Def.StartAt != wantStart || cc.Full != "public.c" || cc.Def.StreamFull() != "public."+map[catalog.ObjectID]string{2: "jobs", 3: "log"}[cc.Def.Stream] {
			t.Errorf("bind %q = %+v, want the start %d", sql, cc.Def, wantStart)
		}
	}
}

// CREATE CONSUMER takes the defaults for the settings that it does not
// write, and ALTER CONSUMER changes only the settings that it writes, and
// checks the retry delays of the result.
func TestTheDefinitionOfAConsumer(t *testing.T) {
	c := newStreamsCatalog()
	s, err := bindIn(t, "CREATE CONSUMER c ON log (start_at = '1970-01-01T00:00:02+00:00', dead_letter_max_size = NULL)", c, c)
	if err != nil {
		t.Fatal(err)
	}
	want := catalog.Consumer{
		Stream: 3, StreamSchema: "public", StreamName: "log", Filter: "#", StartAt: catalog.StartTime, StartAtMicros: 2_000_000,
		MaxInflightPerTenant: 16, AckWaitMicros: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 300_000_000,
		HasDeadLetterMaxAge: true, DeadLetterMaxAge: 14 * 24 * 3600 * 1_000_000,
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
	old.RetryDelayMaxMicros, old.MaxDeliver = 1_000_000, 3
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
		"CREATE CONSUMER IF NOT EXISTS mail ON nope (filter = '')": {},
		"CREATE CONSUMER IF NOT EXISTS log ON jobs":                {},
		"DROP CONSUMER IF EXISTS nope":                             {},
		"DROP CONSUMER IF EXISTS log":                              {},
		"CREATE CONSUMER mail ON log":                              reasons.ObjectAlreadyExists,
		"DROP CONSUMER log":                                        reasons.ObjectNotFound,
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
