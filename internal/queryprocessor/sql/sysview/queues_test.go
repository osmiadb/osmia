package sysview

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// eventCatalog writes the namespace public with the tenant type tk_string
// and these objects to s, and returns the Queue:
//
//	TABLE accounts (id INT64, PRIMARY KEY (id))
//	STREAM audit (note STRING, CONSTRAINT short CHECK (length(note) < 10))
//	  WITH (max_age = '1 hour')
//	QUEUE jobs (tn tk_string, n INT64 DEFAULT 1, d INT64 AS (n * 2) STORED,
//	  CONSTRAINT positive CHECK (n > 0), LINK acct (n) REFERENCES accounts)
//	  TENANT KEY (tn) WITH (max_size = '2 MiB', max_size_per_tenant =
//	  '1 MiB', max_inflight_per_tenant = 4, dead_letter_max_age = '1 day')
func eventCatalog(t *testing.T, s *state) *catalog.Queue {
	t.Helper()
	s.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	s.tenantType(t)
	accounts := catalog.NewTable(30)
	if _, err := accounts.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := accounts.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	s.object(t, catalog.PublicID, "accounts", accounts)

	audit := catalog.NewStream(31)
	audit.MaxAge = opt.Some(ids.DurationMicrosOf(time.Hour))
	audit.Schema = catalog.EventSchema{
		ColumnSchema: catalog.ColumnSchema{
			Columns:         []catalog.Column{{ID: 1, Name: "note", Type: types.Of(types.String)}},
			MaxColumnID:     1,
			MaxConstraintID: 1,
			Checks:          []catalog.Check{{ID: 1, Name: "short", Condition: catalog.Expression{SQL: "length(note) < 10"}}},
		},
	}
	s.object(t, catalog.PublicID, "audit", audit)

	jobs := &catalog.Queue{
		ID: 32,
		Schema: catalog.EventSchema{
			ColumnSchema: catalog.ColumnSchema{
				Columns: []catalog.Column{
					{ID: 1, Name: "tn", Type: typestest.Tenant(types.Of(types.String))},
					{ID: 2, Name: "n", Type: types.Of(types.Int64), Default: &catalog.Expression{SQL: "1"}},
					{ID: 3, Name: "d", Type: types.Of(types.Int64), Generated: &catalog.Expression{SQL: "n * 2"}},
				},
				MaxColumnID:     3,
				MaxConstraintID: 1,
				MaxLinkID:       1,
				TenantColumn:    1,
				TenantType:      typestest.TenantTypeID,
				Checks:          []catalog.Check{{ID: 1, Name: "positive", Condition: catalog.Expression{SQL: "n > 0"}}},
				Links:           []catalog.Link{{ID: 1, Name: "acct", Columns: []catalog.ColumnID{2}, TargetTable: accounts.ID, TargetSchema: "public", TargetName: "accounts"}},
			},
		},
		MaxSize:              opt.Some[uint64](2 << 20),
		MaxSizePerTenant:     opt.Some[uint64](1 << 20),
		DeliveryPolicy:       catalog.DeliveryPolicy{AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000, DeadLetterMaxAge: opt.Some(ids.DurationMicrosOf(24 * time.Hour))},
		TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](4)},
	}
	s.object(t, catalog.PublicID, "jobs", jobs)
	return jobs
}

// The views of the columns, the links, and the constraints show the
// columns of the events of the Streams and the Queues, their links, and
// their CHECK constraints next to those of the tables, by (schema_name,
// object_type, object_name). system.streams and system.queues show the
// scope, the tenant type, and the TENANT KEY column of each, with their
// settings.
func TestTheViewsOfTheDefinitionsListTheStreamsAndTheQueues(t *testing.T) {
	s := newState()
	eventCatalog(t, s)
	c := s.context(t, "")
	for _, tc := range []struct {
		view systemviews.View
		want []string
	}{
		{systemviews.Columns, []string{
			"'public' | 'QUEUE' | 'jobs' | 'tn' | 1 | 'public.tk_string' | FALSE | NULL | NULL | FALSE | NULL | NULL",
			"'public' | 'QUEUE' | 'jobs' | 'n' | 2 | 'INT64' | FALSE | '1' | NULL | FALSE | NULL | NULL",
			"'public' | 'QUEUE' | 'jobs' | 'd' | 3 | 'INT64' | FALSE | NULL | 'n * 2' | FALSE | NULL | NULL",
			"'public' | 'STREAM' | 'audit' | 'note' | 1 | 'STRING' | FALSE | NULL | NULL | FALSE | NULL | NULL",
			"'public' | 'TABLE' | 'accounts' | 'id' | 1 | 'INT64' | FALSE | NULL | NULL | FALSE | NULL | NULL",
		}},
		{systemviews.Links, []string{
			"'public' | 'QUEUE' | 'jobs' | 'acct' | ['n'] | 'public' | 'accounts' | FALSE | ['id']",
		}},
		{systemviews.Constraints, []string{
			"'public' | 'QUEUE' | 'jobs' | 'positive' | 'CHECK' | [] | 'n > 0' | NULL",
			"'public' | 'STREAM' | 'audit' | 'short' | 'CHECK' | [] | 'length(note) < 10' | NULL",
			"'public' | 'TABLE' | 'accounts' | '_pkey' | 'PRIMARY_KEY' | ['id'] | NULL | 1",
		}},
		{systemviews.Streams, []string{
			"'public' | 'audit' | 'GLOBAL' | NULL | NULL | INTERVAL 3600000000 µs | NULL | NULL | 'REJECT'",
		}},
		{systemviews.Queues, []string{
			"'public' | 'jobs' | 'TENANT' | 'public.tk_string' | 'tn' | 2097152 | 1048576 | 4 | NULL | INTERVAL 30000000 µs | 20 | 100 | INTERVAL 1000000 µs | INTERVAL 300000000 µs | INTERVAL 86400000000 µs | NULL | NULL | INTERVAL 86400000000 µs | 67108864",
		}},
	} {
		if got := read(t, tc.view, c); !slices.Equal(got, tc.want) {
			t.Errorf("%s has the rows\n%s\nwant\n%s", tc.view, strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
		}
	}
}

// system.queue_stats sums what every shard holds of the events of a Queue
// and of their deliveries, and system.queue_tenants has a row for each
// tenant with events that the Queue keeps, visible or scheduled, or holds
// in its DLQ. In both, inflight_count is the sum of the events in each
// state, and utilization_pct is the use of max_size on the fullest shard,
// or of max_size_per_tenant by the tenant. A Query with a tenant sees the
// row of its tenant alone.
func TestTheQueueViewsReadTheStateOfEachShard(t *testing.T) {
	s, shard := newState(), newState()
	q := eventCatalog(t, s)
	now := time.Unix(1000, 0)
	acme, beta, later := keyspace.ForTenant(typestest.TenantTypeID, "acme"), keyspace.ForTenant(typestest.TenantTypeID, "beta"), keyspace.ForTenant(typestest.TenantTypeID, "later")
	acmeEvents := events{visible: 2, visibleBytes: 1<<19 - 1<<10, oldest: now.Add(-3 * time.Second).UnixMicro(), scheduled: 1, scheduledBytes: 1 << 10, next: now.Add(5 * time.Second).UnixMicro()}
	laterEvents := events{scheduled: 2, scheduledBytes: 1 << 10, next: now.Add(2 * time.Second).UnixMicro()}
	putShard(t, s, q.ID, acmeEvents)
	if err := putTenant(s, q.ID, acme, 0, acmeEvents); err != nil {
		t.Fatal(err)
	}
	putShard(t, shard, q.ID, laterEvents)
	if err := putTenant(shard, q.ID, later, 10, laterEvents); err != nil {
		t.Fatal(err)
	}
	part, err := streamkey.EncodeStreamTenantPart(beta)
	if err != nil {
		t.Fatal(err)
	}
	if err := shard.Put(streamkey.StreamShardMinPosKey(q.ID, 5, streamkey.StreamOwnerConsumer(q.ID)), part); err != nil {
		t.Fatal(err)
	}
	stats := func(on *state, kt keyspace.Tenant, st consumerkey.ConsumerTenantStats) {
		key, err := consumerkey.ConsumerTenantStatsKey(q.ID, kt)
		if err != nil {
			t.Fatal(err)
		}
		if err := on.Put(key, consumerkey.EncodeConsumerTenantStats(st)); err != nil {
			t.Fatal(err)
		}
	}
	stats(s, acme, consumerkey.ConsumerTenantStats{InStream: consumerkey.ConsumerBandCounts{
		PendingCount: 1, DeliveringCount: 1, BlockedKeyCount: 1, OldestPendingAt: ids.EpochMicros(now.Add(-3 * time.Second).UnixMicro()),
	}})
	stats(shard, beta, consumerkey.ConsumerTenantStats{
		OutOfStream: consumerkey.ConsumerBandCounts{RetryWaitingCount: 1, DeferredCount: 2}, OutOfStreamBytes: 9, DLQCount: 2, DLQBytes: 30,
	})
	if err := shard.Put(consumerkey.ConsumerShardMetaKey(q.ID), consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{
		ShardInProcessCount: 3, ShardDLQCount: 2, ShardDLQBytes: 30, DLQDroppedCount: 4,
	})); err != nil {
		t.Fatal(err)
	}
	ctx := func(tn string) *Context {
		var c *Context
		if tn == "*" {
			c = s.crossContext(t)
		} else {
			c = s.context(t, tn)
		}
		c.Now = now
		c.SystemLookup = func(_ *catalog.Table, lower, upper []byte, fn func(key, value []byte) error) error {
			if err := s.scan(lower, upper, fn); err != nil {
				return err
			}
			return shard.scan(lower, upper, fn)
		}
		c.Server.ConsumerWorkers = func(id catalog.ObjectID) uint64 { return uint64(id) - 30 }
		// The tenant rows of the shard of the test: one shard holds acme,
		// and the other beta and later.
		c.Look = func(lower, upper []byte, fn func(key, value []byte) error) error {
			if err := s.scan(lower, upper, fn); err != nil {
				return err
			}
			return shard.scan(lower, upper, fn)
		}
		return c
	}
	stat := "'public' | 'jobs' | 'TENANT' | 'ACTIVE' | NULL | 2 | 1 | 4 | 1 | 1 | 2 | 525312 | 25 | INTERVAL 3000000 µs | 1 | 3 | TIMESTAMP 1002000000 µs | 2 | 30 | 30 | 4 | 0 | 0"
	if got := read(t, systemviews.QueueStats, ctx("")); !slices.Equal(got, []string{stat}) {
		t.Errorf("system.queue_stats = %q, want %q", got, stat)
	}
	tenants := []string{
		"'public' | 'jobs' | 'public.tk_string' | 'acme' | 1 | 1 | 1 | 0 | 0 | 524288 | 50 | INTERVAL 3000000 µs | 1 | 1 | TIMESTAMP 1005000000 µs | 0 | 0 | 0 | 0 | 0",
		"'public' | 'jobs' | 'public.tk_string' | 'beta' | 0 | 3 | 0 | 1 | 2 | 0 | 0 | NULL | 0 | 0 | NULL | 2 | 30 | 39 | 0 | 0",
		"'public' | 'jobs' | 'public.tk_string' | 'later' | 0 | 0 | 0 | 0 | 0 | 1024 | 0.09765625 | NULL | 0 | 2 | TIMESTAMP 1002000000 µs | 0 | 0 | 0 | 0 | 0",
	}
	if got := read(t, systemviews.QueueTenants, ctx("*")); !slices.Equal(got, tenants) {
		t.Errorf("system.queue_tenants has the rows\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(tenants, "\n"))
	}
	if got := read(t, systemviews.QueueTenants, ctx("beta")); !slices.Equal(got, tenants[1:2]) {
		t.Errorf("system.queue_tenants of beta = %q, want %q", got, tenants[1:2])
	}
}

func TestQueueViewsShowLiveCompletedSettingsAndCompletedOnlyTenants(t *testing.T) {
	s := newState()
	q := eventCatalog(t, s)
	q.CompletedMaxAge = opt.Some[ids.DurationMicros](3600_000_000)
	q.CompletedMaxSize = opt.Some[uint64](4 << 20)
	s.object(t, catalog.PublicID, "jobs", q)
	done := keyspace.ForTenant(typestest.TenantTypeID, "done")
	putCompleted(t, s, q.ID, keyspace.NoTenant(), 4, 600, 100)
	putCompleted(t, s, q.ID, done, 4, 600, 100)
	ctx := func(tn string) *Context {
		var c *Context
		if tn == "*" {
			c = s.crossContext(t)
		} else {
			c = s.context(t, tn)
		}
		c.Now = time.Unix(1000, 0)
		c.SystemLookup = func(_ *catalog.Table, lower, upper []byte, fn func(key, value []byte) error) error {
			return s.scan(lower, upper, fn)
		}
		return c
	}
	if got := read(t, systemviews.Queues, ctx("")); len(got) != 1 || !strings.HasSuffix(got[0], " | INTERVAL 3600000000 µs | 4194304") {
		t.Errorf("system.queues = %q, want 1h and 4194304", got)
	}
	if got := read(t, systemviews.QueueStats, ctx("")); len(got) != 1 || !strings.HasSuffix(got[0], " | 4 | 600") {
		t.Errorf("system.queue_stats = %q, want completed 4 | 600", got)
	}
	wantDone := []string{
		"'public' | 'jobs' | 'public.tk_string' | 'done' | 0 | 0 | 0 | 0 | 0 | 0 | 0 | NULL | 0 | 0 | NULL | 0 | 0 | 0 | 4 | 600",
	}
	if got := read(t, systemviews.QueueTenants, ctx("*")); !slices.Equal(got, wantDone) {
		t.Errorf("system.queue_tenants(*) = %v, want %v", got, wantDone)
	}
	if got := read(t, systemviews.QueueTenants, ctx("done")); !slices.Equal(got, wantDone) {
		t.Errorf("system.queue_tenants(done) = %v, want %v", got, wantDone)
	}
}
