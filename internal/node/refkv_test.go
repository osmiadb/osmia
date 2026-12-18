package node

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// globalProjection returns what the projection of the SHARED tables must
// hold for the last state of the Global Shard of n: the keys of the catalog
// and of the data of the SHARED tables, the bytes of that data, and the LSN
// and the catalog version of the state. It reads the state while no entry
// is applied.
func globalProjection(n *Node) (map[string]string, refRoot, error) {
	n.global.applyMu.Lock()
	defer n.global.applyMu.Unlock()
	v, err := n.global.machine.Views().View()
	if err != nil {
		return nil, refRoot{}, err
	}
	defer func() { _ = v.Close() }()
	want := map[string]string{}
	put := func(key, value []byte) error {
		want[string(key)] = string(value)
		return nil
	}
	for _, k := range keys.Kinds() {
		if k.Catalog() {
			if err := v.Scan(k.Tag(), k.End(), put); err != nil {
				return nil, refRoot{}, err
			}
		}
	}
	var total int64
	err = catalog.Scan(v.Scan).SharedTables(func(id catalog.ObjectID) error {
		for _, span := range sharedSpans(id) {
			err := v.Scan(span.Start, span.End, func(key, value []byte) error {
				total += int64(len(key) + len(value))
				return put(key, value)
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
	return want, refRoot{published: v.LSN(), catalog: v.CatalogVersion(), bytes: total}, err
}

// refMatchesGlobal checks that the projection of n holds the catalog and
// the SHARED tables of the last state of its Global Shard, at its LSN and
// catalog version, with the bytes of their data.
func refMatchesGlobal(n *Node) error {
	want, root, err := globalProjection(n)
	if err != nil {
		return err
	}
	n.global.applyMu.Lock()
	defer n.global.applyMu.Unlock()
	got := map[string]string{}
	err = n.ref.store.Scan([]byte{0}, nil, func(key, value []byte) error {
		got[string(key)] = string(value)
		return nil
	})
	if err != nil {
		return err
	}
	if !maps.Equal(got, want) {
		return fmt.Errorf("the projection holds %d keys, and the Global Shard %d keys of the catalog and of the SHARED tables", len(got), len(want))
	}
	have := n.ref.root
	if have.published != root.published || have.catalog != root.catalog || have.bytes != root.bytes {
		return fmt.Errorf("the projection is at LSN %d, catalog %d, with %d bytes, want LSN %d, catalog %d, with %d bytes", have.published, have.catalog, have.bytes, root.published, root.catalog, root.bytes)
	}
	return nil
}

// openRefNode opens and leads a node in dir with the limit max of the data
// of the SHARED tables.
func openRefNode(t *testing.T, dir string, maxShared int64) (*Node, *queryprocessor.Processor) {
	t.Helper()
	h, _, codes := testHalter()
	n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop, MaxSharedDataBytes: maxShared}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if len(*codes) != 0 {
			t.Errorf("unexpected halt codes: %v", *codes)
		}
	})
	p, err := n.Lead(t.Context())
	if err != nil {
		_ = n.Close(context.Background(), false)
		t.Fatalf("Lead: %v", err)
	}
	return n, p
}

// mustRun runs the statements sql in one transaction of the tenant tn.
func mustRun(t *testing.T, p *queryprocessor.Processor, tn tenant.Key, sql ...string) {
	t.Helper()
	for _, s := range sql {
		if _, err := executeTx(p, t.Context(), tn, []queryprocessor.Step{{SQL: s}}, nil, nil); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
}

// The projection holds the catalog and the SHARED tables of the Global
// Shard, and their bytes, after each entry. An entry that writes only a
// GLOBAL table moves its LSN, and writes no key of it and no entry of its
// history.
func TestRefKVProjectsTheSharedTablesOfTheGlobalShard(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	mustRun(t, p, tenant.Key{},
		"CREATE TABLE plans (id INT64, name STRING, lim INT64, PRIMARY KEY (id), INDEX (lim)) SHARED",
		"CREATE TABLE internal (id INT64, v STRING, PRIMARY KEY (id))")
	check := func(step string) {
		t.Helper()
		if err := refMatchesGlobal(n); err != nil {
			t.Fatalf("after %s: %v", step, err)
		}
	}
	check("the DDL")

	// The first write catches the catalog of the Global Shard up, which
	// changes the projection.
	mustRun(t, p, tenant.Key{}, "INSERT INTO internal (id, v) VALUES (0, '')")
	check("the catch-up of the catalog")
	lastRef := refRootOf(n).lastRef
	history := n.ref.history.Size()
	mustRun(t, p, tenant.Key{}, "INSERT INTO internal (id, v) VALUES (1, 'a'), (2, 'b')")
	check("a write of a GLOBAL table")
	if got := refRootOf(n).lastRef; got != lastRef {
		t.Fatalf("a write of a GLOBAL table changed the projection at LSN %d, want the last change at LSN %d", got, lastRef)
	}
	if got := n.ref.history.Size(); got != history {
		t.Fatalf("a write of a GLOBAL table added %d bytes to the history of the projection, want 0", got-history)
	}

	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, name, lim) VALUES (1, 'free', 10), (2, 'pro', 100), (3, 'team', 1000)")
	check("an INSERT of SHARED rows")
	if got := refRootOf(n).lastRef; got != refRootOf(n).published {
		t.Fatalf("an INSERT of SHARED rows changed the projection last at LSN %d, want its LSN %d", got, refRootOf(n).published)
	}
	if n.ref.history.Size() <= history {
		t.Fatal("an INSERT of SHARED rows added nothing to the history of the projection")
	}
	if _, root, _ := globalProjection(n); root.bytes == 0 {
		t.Fatal("the SHARED rows have no bytes")
	}
	mustRun(t, p, tenant.Key{}, "UPDATE plans SET name = 'f', lim = 11 WHERE id = 1")
	check("an UPDATE of a SHARED row")
	mustRun(t, p, tenant.Key{}, "DELETE FROM plans WHERE id = 2")
	check("a DELETE of a SHARED row")
	mustRun(t, p, tenant.Key{}, "TRUNCATE TABLE plans")
	check("a TRUNCATE of a SHARED table")
	if refRootOf(n).bytes != 0 {
		t.Fatalf("the SHARED tables hold %d bytes after the TRUNCATE, want 0", refRootOf(n).bytes)
	}
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, name, lim) VALUES (4, 'x', 1)")
	mustRun(t, p, tenant.Key{}, "DROP TABLE plans")
	check("a DROP of a SHARED table")
}

// A node opens on its projection when the root of the projection names the
// state of the Global Shard, and rebuilds it from the Global Shard when the
// root names another state.
func TestRefKVRebuildsWhenItsRootDoesNotNameTheStateOfTheGlobalShard(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	n, p := openRefNode(t, dir, 0)
	mustRun(t, p, tenant.Key{}, "CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED", "CREATE TABLE internal (id INT64, PRIMARY KEY (id))")
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, lim) VALUES (1, 10), (2, 20)")
	// The last entries change no key of the projection, so only the
	// checkpoint writes their LSN to its root.
	mustRun(t, p, tenant.Key{}, "INSERT INTO internal (id) VALUES (1)", "INSERT INTO internal (id) VALUES (2)")
	if refRootOf(n).lastRef == refRootOf(n).published {
		t.Fatal("the last entry changed the projection")
	}
	if err := n.Close(context.Background(), true); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopen := func(step string) *Node {
		t.Helper()
		n, _ := openRefNode(t, dir, 0)
		if err := refMatchesGlobal(n); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		return n
	}
	n = reopen("the open after a checkpoint")
	if written, _ := n.ref.store.Batches(); written != 0 {
		t.Fatalf("the open on a projection whose root names the state of the Global Shard wrote %d batches, want 0", written)
	}
	if err := n.Close(context.Background(), true); err != nil {
		t.Fatalf("Close: %v", err)
	}

	store, err := kv.Open(vfs.OS{}, filepath.Join(dir, RefKVDir), kv.Options{Clock: clock.Real{}, Group: keyspace.Group})
	if err != nil {
		t.Fatalf("open the projection: %v", err)
	}
	var b kv.Batch
	b.Set(append(tablekey.TableRowGroupSpan(1<<40).Start, 'x'), []byte("stale"))
	b.SetApplied(refRoot{published: 1 << 40}.encode())
	if err := errors.Join(store.Write(&b), store.Flush(), store.Close()); err != nil {
		t.Fatalf("write a root of another state: %v", err)
	}
	n = reopen("the open on a root of another state")
	if err := n.Close(context.Background(), true); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// A write of a SHARED table that makes the data of the SHARED tables larger
// than the limit fails with SIZE_LIMIT_EXCEEDED, up to the exact byte. A
// write that makes the data no larger runs over the limit.
func TestSharedDataSizeLimit(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	n, p := openRefNode(t, dir, 0)
	mustRun(t, p, tenant.Key{}, "CREATE TABLE plans (id INT64, name STRING, PRIMARY KEY (id), INDEX (name)) SHARED")
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, name) VALUES (1, 'aaaa')")
	row := refRootOf(n).bytes
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, name) VALUES (2, 'aaab')")
	if got := refRootOf(n).bytes; got != 2*row {
		t.Fatalf("two rows of one size hold %d bytes, want %d", got, 2*row)
	}
	if err := n.Close(context.Background(), true); err != nil {
		t.Fatalf("Close: %v", err)
	}

	exceeds := func(step string, err error) {
		t.Helper()
		sharedLimitExceeded(t, step, err)
	}
	insert := func(p *queryprocessor.Processor, id int, name string) error {
		_, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: fmt.Sprintf("INSERT INTO plans (id, name) VALUES (%d, '%s')", id, name)}}, nil, nil)
		return err
	}

	n, p = openRefNode(t, dir, 3*row)
	if err := insert(p, 3, "aaac"); err != nil {
		t.Fatalf("an INSERT up to the limit: %v", err)
	}
	exceeds("an INSERT of a row past the limit", insert(p, 4, "aaad"))
	exceeds("an INSERT one byte past the limit", insert(p, 4, ""))
	if err := n.Close(context.Background(), true); err != nil {
		t.Fatalf("Close: %v", err)
	}

	n, p = openRefNode(t, dir, row)
	exceeds("an INSERT over the limit", insert(p, 4, "a"))
	exceeds("an UPDATE that makes a row larger over the limit", func() error {
		_, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "UPDATE plans SET name = 'aaaaa' WHERE id = 1"}}, nil, nil)
		return err
	}())
	mustRun(t, p, tenant.Key{}, "UPDATE plans SET name = 'a' WHERE id = 1")
	mustRun(t, p, tenant.Key{}, "DELETE FROM plans WHERE id = 2")
	mustRun(t, p, tenant.Key{}, "TRUNCATE TABLE plans")
	if err := insert(p, 5, "aaaa"); err != nil {
		t.Fatalf("an INSERT after the TRUNCATE made room: %v", err)
	}
	if err := refMatchesGlobal(n); err != nil {
		t.Fatal(err)
	}
	if err := n.Close(context.Background(), true); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// sharedLimitExceeded checks that the step failed at the limit of the data
// of the SHARED tables.
func sharedLimitExceeded(t *testing.T, step string, err error) {
	t.Helper()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.SizeLimitExceeded {
		t.Fatalf("%s = %v, want SIZE_LIMIT_EXCEEDED", step, err)
	}
	if meta := errMetadata(t, de); meta["limit"] != "shared_data_size" {
		t.Fatalf("%s has the metadata %v, want the limit shared_data_size", step, meta)
	}
}

// The limit of the data of the SHARED tables counts the chunks of their
// bitmap indexes, which the Adjudicator writes: an INSERT that adds a
// chunk passes only up to the limit, an UPDATE that makes a row smaller
// but adds a chunk fails at the limit, and an UPDATE that makes a row
// larger but deletes a chunk passes at the limit.
func TestSharedDataSizeCountsTheChunksOfBitmapIndexes(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	run := func(p *queryprocessor.Processor, sql string) error {
		_, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: sql}}, nil, nil)
		return err
	}
	closeNode := func(n *Node) {
		t.Helper()
		if err := refMatchesGlobal(n); err != nil {
			t.Fatal(err)
		}
		if err := n.Close(context.Background(), true); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	n, p := openRefNode(t, dir, 0)
	mustRun(t, p, tenant.Key{}, "CREATE TABLE plans (id INT64, name STRING, note STRING, PRIMARY KEY (id), INDEX (name)) SHARED")
	empty := refRootOf(n).bytes
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, name, note) VALUES (1, 'aaaa', '')")
	row := refRootOf(n).bytes - empty
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, name, note) VALUES (2, 'aaaa', '')", "INSERT INTO plans (id, name, note) VALUES (3, 'zzzz', '')")
	base := refRootOf(n).bytes
	closeNode(n)

	const insert = "INSERT INTO plans (id, name, note) VALUES (4, 'yyyy', '')"
	n, p = openRefNode(t, dir, base+row-1)
	sharedLimitExceeded(t, "an INSERT with a new chunk one byte past the limit", run(p, insert))
	closeNode(n)

	n, p = openRefNode(t, dir, base+row)
	if err := run(p, insert); err != nil {
		t.Fatalf("an INSERT with a new chunk up to the limit: %v", err)
	}
	full := refRootOf(n).bytes
	if full != base+row {
		t.Fatalf("the data of the SHARED tables holds %d bytes, want %d", full, base+row)
	}
	closeNode(n)

	n, p = openRefNode(t, dir, full)
	sharedLimitExceeded(t, "an UPDATE that makes a row smaller and adds a chunk", run(p, "UPDATE plans SET name = 'aa' WHERE id = 1"))
	if err := run(p, "UPDATE plans SET name = 'aaaa', note = 'xx' WHERE id = 3"); err != nil {
		t.Fatalf("an UPDATE that makes a row larger and deletes a chunk at the limit: %v", err)
	}
	if got := refRootOf(n).bytes; got >= full {
		t.Fatalf("the data of the SHARED tables holds %d bytes after the UPDATE that deletes a chunk, want less than %d", got, full)
	}
	closeNode(n)
}

// oneShardTenants returns two tenants of the tenant type tk_string of the
// catalog of p on one Tenant Shard, and the shard.
func oneShardTenants(t *testing.T, p *queryprocessor.Processor) (tenant.Key, tenant.Key, string) {
	t.Helper()
	first := map[string]tenant.Key{}
	typeID := tkTenant(t, p, "x").TypeID()
	for i := range 200 {
		tn, err := tenant.Parse(typeID, fmt.Sprintf("tenant-%03d", i), "the tenant ID")
		if err != nil {
			t.Fatal(err)
		}
		id, _ := tn.Get()
		sid := shardmap.Default().ShardForTenant(ids.TenantTypeID(tn.TypeID()), id)
		if other, ok := first[string(sid)]; ok && sid != DefaultShardID {
			return other, tn, string(sid)
		}
		first[string(sid)] = tn
	}
	t.Fatal("found no two tenants of one shard")
	return tenant.Key{}, tenant.Key{}, ""
}

// Each snapshot of a tenant on its Tenant Shard waits for the commits of the
// tenant whose reads of SHARED tables the node was checking: a Query, an
// ExecuteTx, and the begin of a Transaction. A snapshot of another tenant of
// the shard waits for none of them.
func TestTenantSnapshotsWaitForTheRefTicketsOfTheirTenantOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("Close: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		}()
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("Lead: %v", err)
		}
		ta, tb, shard := oneShardTenants(t, p)
		mustRun(t, p, tenant.Key{}, "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING", "CREATE TABLE items (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)")
		reads := []func(tn tenant.Key) error{
			func(tn tenant.Key) error {
				_, err := queryInts(t.Context(), p, tn, "SELECT id FROM items")
				return err
			},
			func(tn tenant.Key) error { return execOn(t.Context(), p, tn, "SELECT id FROM items") },
			func(tn tenant.Key) error {
				return p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tn}, func(*queryprocessor.Interactive) (queryprocessor.End, error) {
					return queryprocessor.Rollback, nil
				})
			},
		}
		adj := n.byID[ids.ShardID(shard)].adj.Load()
		gen := adj.AcquireRefTicket(refTenantOf(ta))
		done := make(chan struct{}, len(reads))
		calls := testworkers.Start(len(reads), func(i int) error {
			defer func() { done <- struct{}{} }()
			return reads[i](ta)
		})
		synctest.Wait()
		if len(done) != 0 {
			adj.ReleaseRefTicket(refTenantOf(ta), gen, false)
			_ = calls.Wait()
			t.Fatalf("%d reads of the tenant began while a commit of the tenant held its ticket, want 0", len(done))
		}
		for i, read := range reads {
			if err := read(tb); err != nil {
				t.Fatalf("the read %d of another tenant of the shard: %v", i, err)
			}
		}
		adj.ReleaseRefTicket(refTenantOf(ta), gen, false)
		if err := calls.Wait(); err != nil {
			t.Fatalf("the reads of the tenant after the release of the ticket: %v", err)
		}
	})
}

// A CROSS TENANT query that reads no SHARED table waits, before it takes
// the snapshot of each Tenant Shard, for the commits of every tenant of the
// shard whose reads of SHARED tables the node was checking.
func TestACrossTenantQueryWaitsForTheRefTicketsOfEveryTenant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("Close: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		}()
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("Lead: %v", err)
		}
		ta, _, shard := oneShardTenants(t, p)
		mustRun(t, p, tenant.Key{}, "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING", "CREATE TABLE items (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)")
		adj := n.byID[ids.ShardID(shard)].adj.Load()
		gen := adj.AcquireRefTicket(refTenantOf(ta))
		done := make(chan struct{}, 1)
		calls := testworkers.Start(1, func(int) error {
			defer func() { done <- struct{}{} }()
			_, err := queryInts(t.Context(), p, tenant.Key{}, "CROSS TENANT SELECT id FROM items")
			return err
		})
		synctest.Wait()
		if len(done) != 0 {
			adj.ReleaseRefTicket(refTenantOf(ta), gen, false)
			_ = calls.Wait()
			t.Fatal("the CROSS TENANT query began while a commit of a tenant held its ticket")
		}
		adj.ReleaseRefTicket(refTenantOf(ta), gen, false)
		if err := calls.Wait(); err != nil {
			t.Fatalf("the CROSS TENANT query after the release of the ticket: %v", err)
		}
	})
}

// refTenantOf returns the tenant of the keys of tn.
func refTenantOf(tn tenant.Key) keyspace.Tenant {
	id, _ := tn.Get()
	return keyspace.ForTenant(ids.TenantTypeID(tn.TypeID()), id)
}

// An interactive Transaction of a tenant reads the SHARED tables at its
// first read of one, and fails that read with TX_CONFLICT when an entry of
// the Global Shard after its begin wrote into the table that it reads, or
// changed the catalog. Its begin opens no snapshot of the SHARED tables.
func TestALazyTransactionChecksEachSharedTableAtItsFirstRead(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	ta, _, shardA, _ := distinctShardTenants(t, p)
	mustRun(t, p, tenant.Key{},
		"CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED",
		"CREATE TABLE tiers (id INT64, name STRING, PRIMARY KEY (id)) SHARED",
		"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING", "CREATE TABLE items (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)")
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, lim) VALUES (1, 10)", "INSERT INTO tiers (id, name) VALUES (1, 'gold')")
	proc := n.byID[ids.ShardID(shardA)].proc
	read := func(it *queryprocessor.Interactive, sql string) (int64, error) {
		res, err := it.Execute(queryprocessor.Step{SQL: sql})
		if err != nil {
			return 0, err
		}
		return res.Rows[0][0].AsInt64(), nil
	}
	conflict := func(step string, err error) {
		t.Helper()
		if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.TxConflict {
			t.Fatalf("%s = %v, want TX_CONFLICT", step, err)
		}
	}

	err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: ta}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if got := proc.Snapshots().Len(); got != 1 {
			t.Fatalf("the begin opened %d snapshots on the Tenant Shard, want 1", got)
		}
		mustRun(t, p, tenant.Key{}, "UPDATE tiers SET name = 'silver' WHERE id = 1")
		if got, err := read(it, "SELECT lim FROM plans WHERE id = 1"); err != nil || got != 10 {
			t.Fatalf("the first read of a SHARED table that no entry wrote after the begin = %d, %v, want 10", got, err)
		}
		if got := proc.Snapshots().Len(); got != 2 {
			t.Fatalf("the first read of a SHARED table holds %d snapshots on the Tenant Shard, want 2", got)
		}
		mustRun(t, p, tenant.Key{}, "UPDATE plans SET lim = 20 WHERE id = 1")
		if got, err := read(it, "SELECT lim FROM plans WHERE id = 1"); err != nil || got != 10 {
			t.Fatalf("a read of the pinned SHARED table after a later write = %d, %v, want 10", got, err)
		}
		_, err := read(it, "SELECT id FROM tiers")
		return queryprocessor.Rollback, err
	})
	conflict("the first read of a SHARED table that an entry wrote after the begin", err)
	if got := proc.Snapshots().Len(); got != 0 {
		t.Fatalf("the Tenant Shard holds %d snapshots after the transaction, want 0", got)
	}

	err = p.Transaction(t.Context(), queryprocessor.Begin{Tenant: ta}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		mustRun(t, p, tenant.Key{}, "UPDATE plans SET lim = 30 WHERE id = 1")
		_, err := read(it, "SELECT lim FROM plans WHERE id = 1")
		return queryprocessor.Rollback, err
	})
	conflict("the first read of the first SHARED table after a write of it", err)

	err = p.Transaction(t.Context(), queryprocessor.Begin{Tenant: ta}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		_, meta, err := p.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{{SQL: "ALTER TABLE tiers ADD COLUMN rank INT64 DEFAULT 1"}}, nil, nil)
		if err != nil {
			t.Fatalf("ALTER TABLE: %v", err)
		}
		if err := n.syncer.SyncShardsTo(t.Context(), meta.CatalogVersion, n.global.id); err != nil {
			t.Fatalf("SyncShardsTo: %v", err)
		}
		_, err = read(it, "SELECT lim FROM plans WHERE id = 1")
		return queryprocessor.Rollback, err
	})
	conflict("the first read of a SHARED table after a change of the catalog", err)

	err = p.Transaction(t.Context(), queryprocessor.Begin{Tenant: ta}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if got, err := read(it, "SELECT lim FROM plans WHERE id = 1"); err != nil || got != 30 {
			return queryprocessor.Rollback, fmt.Errorf("the read of the SHARED table = %d, %w, want 30", got, err)
		}
		if _, err := it.Execute(queryprocessor.Step{SQL: "INSERT INTO items (id) VALUES (1)"}); err != nil {
			return queryprocessor.Rollback, err
		}
		return queryprocessor.Commit, nil
	})
	if err != nil {
		t.Fatalf("a transaction that reads a SHARED table and writes: %v", err)
	}
	if got, err := queryInts(t.Context(), p, ta, "SELECT id FROM items"); err != nil || !slices.Equal(got, []int64{1}) {
		t.Fatalf("the rows of the tenant = %v, %v, want [1]", got, err)
	}
}

// refRootOf returns the root that the projection of n published.
func refRootOf(n *Node) refRoot {
	n.ref.mu.Lock()
	defer n.ref.mu.Unlock()
	return n.ref.root
}

// A commit of a run alone on a Tenant Shard whose reads of SHARED tables
// conflict aborts, and ends the run, so the next commit of the shard runs.
func TestARunAloneWhoseSharedReadsConflictEndsTheRun(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	ta, _, shardA, _ := distinctShardTenants(t, p)
	mustRun(t, p, tenant.Key{}, "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING", "CREATE TABLE items (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)")
	mustRun(t, p, ta, "INSERT INTO items (id) VALUES (1)")
	sh := n.byID[ids.ShardID(shardA)]
	a := shardAdjudicator{termAdjudicator{n: n, sh: sh}}
	alone, err := a.Alone(t.Context())
	if err != nil {
		t.Fatalf("Alone: %v", err)
	}
	n.ref.history.ResetFloor(n.ref.publishedLSN() + 1)
	key := []byte("node test key")
	ans, err := alone.Commit(t.Context(), commitrequest.Request{
		Tenant:             refTenantOf(ta),
		Snapshot:           alone.LSN(),
		Writes:             []commitrequest.Range{commitrequest.Point(key)},
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: key, Value: []byte("x")}},
		BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
		SharedSnapshot:     n.ref.publishedLSN(),
		SharedReads:        []commitrequest.Range{{Lower: []byte{0}, Upper: []byte{0xff}}},
	})
	n.ref.history.ResetFloor(n.ref.publishedLSN())
	if err != nil || ans.Kind != commitrequest.Aborted || ans.Reason != commitrequest.BeforeFloor || !ans.SharedConflict {
		t.Fatalf("the commit of the run alone = %+v, %v, want an abort before the floor of the SHARED tables", ans, err)
	}
	mustRun(t, p, ta, "INSERT INTO items (id) VALUES (2)")
}

// A commit of a run alone that reads SHARED tables catches the projection
// up with the Global Shard at its commit, and waits for it without the token
// of serial: a commit of the shard runs during the wait. A write of the
// Global Shard that committed after the run pinned its snapshot of the
// projection, and before a commit of the shard that the run reads, aborts
// the commit of the run with SharedConflict, so the run does not commit
// what it read of the SHARED tables before that write. A commit of the
// shard during the wait that writes into a read of the run aborts it too.
func TestACommitOfARunAloneCatchesUpWithTheGlobalShardOutsideTheTokenOfSerial(t *testing.T) {
	for _, local := range []bool{false, true} {
		t.Run(fmt.Sprintf("a write into a read of the run on the shard %t", local), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				testRunAloneCatchesUp(t, local)
			})
		})
	}
}

func testRunAloneCatchesUp(t *testing.T, local bool) {
	h, _, codes := testHalter()
	n, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("Close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected halt codes: %v", *codes)
		}
	}()
	p, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("Lead: %v", err)
	}
	ta, _, shardA, _ := distinctShardTenants(t, p)
	mustRun(t, p, tenant.Key{}, "CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED", "INSERT INTO plans (id, lim) VALUES (0, 10)")
	synctest.Wait()
	sh := n.byID[ids.ShardID(shardA)]
	a := shardAdjudicator{termAdjudicator{n: n, sh: sh}}
	write := func(key string) commitrequest.Request {
		return commitrequest.Request{
			Tenant:             refTenantOf(ta),
			Snapshot:           sh.log.CommittedLSN(),
			Writes:             []commitrequest.Range{commitrequest.Point([]byte(key))},
			Mutations:          []logentry.Mutation{logentry.TablePut{Key: []byte(key), Value: []byte("x")}},
			BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
		}
	}
	// The run pins its snapshot of the projection. The first write of plans
	// above took what a write of plans takes once, so the next write of
	// plans is the next entry of the Global Shard.
	sharedSnapshot := n.ref.publishedLSN()
	// Then the Global Shard commits a write of plans, which the projection
	// does not hold yet, and then a commit of the shard commits.
	global := n.global.adj.Swap(adjudicator.Start(adjudicator.Config{
		Journal: closedJournal{}, Closed: journal.ErrClosed, Clock: clock.Real{}, Floor: sharedSnapshot + 1, CatalogVersion: n.global.catalogVersion(),
	}))
	if ans, err := a.Commit(t.Context(), write("node test before")); err != nil || ans.Kind != commitrequest.Committed {
		n.global.adj.Store(global)
		t.Fatalf("the commit of the shard before the run = %+v, %v, want Committed", ans, err)
	}
	alone, err := a.Alone(t.Context())
	if err != nil {
		n.global.adj.Store(global)
		t.Fatalf("Alone: %v", err)
	}
	read := "node test read"
	req := write("node test alone")
	req.Snapshot = alone.LSN()
	req.Reads = []commitrequest.Range{commitrequest.Point([]byte(read))}
	req.SharedSnapshot = sharedSnapshot
	req.SharedReads = []commitrequest.Range{{Lower: []byte{0}, Upper: []byte{0xff}}}
	during := write("node test during")
	if local {
		// The write of the Global Shard is out of the reads of the run.
		req.SharedReads = []commitrequest.Range{commitrequest.Point([]byte("node test shared key"))}
		during = write(read)
	}
	type result struct {
		ans commitrequest.Answer
		err error
	}
	inAlone, outside := make(chan result, 1), make(chan result, 1)
	aloneCommit := testworkers.Start(1, func(int) error {
		ans, err := alone.Commit(t.Context(), req)
		inAlone <- result{ans, err}
		return nil
	})
	synctest.Wait()
	outsideCommit := testworkers.Start(1, func(int) error {
		ans, err := a.Commit(t.Context(), during)
		outside <- result{ans, err}
		return nil
	})
	synctest.Wait()
	gotAlone, gotOutside := len(inAlone), len(outside)
	n.global.adj.Store(global)
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, lim) VALUES (1, 10)")
	if err := errors.Join(aloneCommit.Wait(), outsideCommit.Wait()); err != nil {
		t.Fatal(err)
	}
	if lsn := global.AppendedLSN(); lsn != sharedSnapshot+1 {
		t.Fatalf("the write of plans is at the LSN %d of the Global Shard, want %d, the entry that the commit of the run alone waits for", lsn, sharedSnapshot+1)
	}
	if gotAlone != 0 {
		t.Fatal("the commit of the run alone did not catch up with the Global Shard")
	}
	if gotOutside != 1 {
		t.Fatal("a commit of the shard waited while the commit of the run alone caught up with the Global Shard")
	}
	if got := <-outside; got.err != nil || got.ans.Kind != commitrequest.Committed {
		t.Fatalf("the commit of the shard during the wait = %+v, %v, want Committed", got.ans, got.err)
	}
	got := <-inAlone
	if got.err != nil || got.ans.Kind != commitrequest.Aborted || got.ans.Reason != commitrequest.Conflict || got.ans.SharedConflict == local {
		t.Fatalf("the commit of the run alone = %+v, %v, want an abort on a conflict with SharedConflict %t", got.ans, got.err, !local)
	}
	if local && got.ans.Read != 0 {
		t.Errorf("the commit of the run alone conflicted on its read %d, want 0", got.ans.Read)
	}
}

// A commit that reads SHARED tables commits in the term whose Adjudicator
// gave its ticket. When the term ends and a new term of the shard starts
// while the projection catches up, the commit fails with the end of its
// term, and the new term takes no entry of it.
func TestACommitWithSharedReadsStaysInTheTermOfItsTicket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("Close: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		}()
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("Lead: %v", err)
		}
		ta, _, shardA, _ := distinctShardTenants(t, p)
		mustRun(t, p, tenant.Key{}, "CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED")
		synctest.Wait()
		sh := n.byID[ids.ShardID(shardA)]
		views := sh.machine.Views()
		ended := adjudicator.Start(adjudicator.Config{
			Journal: closedJournal{}, Closed: journal.ErrClosed, Clock: clock.Real{}, Floor: sh.log.CommittedLSN(), CatalogVersion: sh.catalogVersion(),
			ReadChunk: queryprocessor.ReadChunk(stateViews{views}), ReadState: stateReader(views), Consumers: consumersOnly(n.consumerSource(sh)),
		})
		live := sh.adj.Swap(ended)
		snapshot, sharedSnapshot := sh.log.CommittedLSN(), n.ref.publishedLSN()
		// The Global Shard seems to have appended an entry that the
		// projection does not hold, so the commit waits for the projection.
		global := n.global.adj.Swap(adjudicator.Start(adjudicator.Config{
			Journal: closedJournal{}, Closed: journal.ErrClosed, Clock: clock.Real{}, Floor: sharedSnapshot + 1, CatalogVersion: n.global.catalogVersion(),
		}))

		key := []byte("node test key")
		type result struct {
			ans commitrequest.Answer
			err error
		}
		done := make(chan result, 1)
		commit := testworkers.Start(1, func(int) error {
			ans, err := shardAdjudicator{termAdjudicator{n: n, sh: sh}}.Commit(t.Context(), commitrequest.Request{
				Tenant:             refTenantOf(ta),
				Snapshot:           snapshot,
				Writes:             []commitrequest.Range{commitrequest.Point(key)},
				Mutations:          []logentry.Mutation{logentry.TablePut{Key: key, Value: []byte("x")}},
				BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
				SharedSnapshot:     sharedSnapshot,
				SharedReads:        []commitrequest.Range{commitrequest.Point([]byte("node test shared key"))},
			})
			done <- result{ans, err}
			return nil
		})
		synctest.Wait()
		n.global.adj.Store(global)
		if len(done) != 0 {
			_ = commit.Wait()
			t.Fatalf("the commit ended before the projection caught up: %+v", <-done)
		}
		ended.StopWaiting()
		sh.adj.Store(live)
		mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, lim) VALUES (1, 10)")
		if err := commit.Wait(); err != nil {
			t.Fatal(err)
		}
		got := <-done
		if !hasReasonOf(got.err, reasons.LeaderUnavailable) {
			t.Fatalf("the commit whose term ended = %+v, %v, want LEADER_UNAVAILABLE", got.ans, got.err)
		}
		if appended := live.AppendedLSN(); appended != snapshot {
			t.Fatalf("the new term appended up to LSN %d after LSN %d", appended, snapshot)
		}
	})
}

// refPublish is what a publish of the projection saw: the LSN that it
// published, the floor of the history, and the LSN that the State Machine
// of the Global Shard had published.
type refPublish struct {
	lsn, floor, applied logentry.LSN
}

// recordRefPublishes records each publish of the projection of n, until
// the test ends. The record returns the publishes up to then.
func recordRefPublishes(t *testing.T, n *Node) func() []refPublish {
	var mu sync.Mutex
	var seen []refPublish
	hook := func(root refRoot) {
		applied, _ := n.global.machine.Views().Applied()
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, refPublish{lsn: root.published, floor: n.ref.history.Floor(), applied: applied})
	}
	n.ref.beforePublish.Store(&hook)
	t.Cleanup(func() { n.ref.beforePublish.Store(nil) })
	return func() []refPublish {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(seen)
	}
}

// The projection publishes an entry of the Global Shard before the State
// Machine of the Global Shard does. So once a write of a SHARED table
// returns, the projection holds it and its bytes, and a read-only
// transaction of a tenant that begins then reads the SHARED table without
// a conflict.
func TestTheProjectionPublishesAnEntryBeforeTheStateMachine(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	ta, _, _, _ := distinctShardTenants(t, p)
	mustRun(t, p, tenant.Key{}, "CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED")
	publishes := recordRefPublishes(t, n)
	_, before := n.ref.sharedData()
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, lim) VALUES (1, 10)")
	lsn := n.global.adj.Load().AppendedLSN()
	if published, bytes := n.ref.sharedData(); published < lsn || bytes <= before {
		t.Fatalf("after the INSERT at LSN %d, the projection is at LSN %d with %d bytes, want the LSN and more than %d bytes", lsn, published, bytes, before)
	}
	for _, seen := range publishes() {
		if seen.applied >= seen.lsn {
			t.Fatalf("the projection published LSN %d after the State Machine of the Global Shard published LSN %d", seen.lsn, seen.applied)
		}
	}
	err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: ta, ReadOnly: true}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		_, err := it.Execute(queryprocessor.Step{SQL: "SELECT lim FROM plans WHERE id = 1"})
		return queryprocessor.Rollback, err
	})
	if err != nil {
		t.Fatalf("a read-only transaction of a tenant after the INSERT: %v", err)
	}
}

// An install of a snapshot of the Global Shard sets the floor of the
// history of the projection before the projection publishes the installed
// state, so a wait for that state ends on the floor.
func TestAnInstallOnTheGlobalShardSetsTheFloorBeforeItPublishes(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	mustRun(t, p, tenant.Key{}, "CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED", "INSERT INTO plans (id, lim) VALUES (1, 10)")
	publishes := recordRefPublishes(t, n)
	n.global.applyMu.Lock()
	v, err := n.global.machine.Views().View()
	if err != nil {
		n.global.applyMu.Unlock()
		t.Fatal(err)
	}
	_, err = n.installed(n.global, v)
	n.global.applyMu.Unlock()
	if err = errors.Join(err, v.Close()); err != nil {
		t.Fatal(err)
	}
	seen := publishes()
	if len(seen) != 1 || seen[0].lsn != v.LSN() || seen[0].floor < v.LSN() {
		t.Fatalf("the install at LSN %d published %+v, want one publish of the LSN with the floor at it", v.LSN(), seen)
	}
	if err := refMatchesGlobal(n); err != nil {
		t.Fatal(err)
	}
}
