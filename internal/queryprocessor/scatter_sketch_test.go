package queryprocessor

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/sketch"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// obsValue returns the values of v and x of the row id of the table obs of
// populateObs: 3,000 distinct values of v, and x NULL for one row of seven.
func obsValue(id int) (string, string) {
	if id%7 == 0 {
		return fmt.Sprintf("v%d", id%3000), "NULL"
	}
	return fmt.Sprintf("v%d", id%3000), fmt.Sprintf("%g", math.Exp(float64(id%101)/17)*float64(1-2*(id%3%2)))
}

// populateObs creates the table obs (tn, id, k, v, x) TENANT KEY (tn) with
// rows rows for each of three tenants on each Data Shard, and returns the
// tenants by their shard and the number of the rows. The rows of each shard
// hit fewer than 2,048 registers of approx_count_distinct(v), and the rows
// of all the shards more.
func populateObs(e *multiEnv, rows int) (map[ids.ShardID][]string, int) {
	e.t.Helper()
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE obs (tn tk_string, id INT64, k INT64, v STRING, x Nullable(FLOAT64), PRIMARY KEY (id)) TENANT KEY (tn)"))
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(e.t, e.query), 3)
	id := 0
	for _, sid := range shardmap.DefaultDataShardIDs() {
		for _, tn := range byShard[sid] {
			var b strings.Builder
			b.WriteString("INSERT INTO obs (id, k, v, x) VALUES ")
			for i := range rows {
				id++
				if i > 0 {
					b.WriteByte(',')
				}
				v, x := obsValue(id)
				fmt.Fprintf(&b, "(%d, %d, '%s', %s)", id, id%3, v, x)
			}
			e.execTenant(tn, step(b.String()))
		}
	}
	return byShard, id
}

// A CROSS TENANT query whose Group runs on each Data Shard apart gives the
// rows, bit for bit, that the same query gives on one store of all the
// rows: the sketches of approx_count_distinct, sparse on each shard and
// dense together, approx_percentile, and the other aggregates that merge,
// with GROUP BY, WHERE, and FILTER. A query of one tenant, or of one row,
// reads it once, from the view of its shard alone.
func TestCrossTenantSketchesGiveTheResultOfOneStore(t *testing.T) {
	e := newMultiEnv(t)
	byShard, _ := populateObs(e, 150)
	one := byShard[shardmap.DefaultDataShardIDs()[3]][1]
	for _, sql := range []string{
		"CROSS TENANT SELECT k, approx_count_distinct(v) AS d, approx_percentile(x, 0.5) AS p, approx_percentile(x, 0) AS p0, approx_percentile(x, 1) AS p1, " +
			"count(*) AS c, count(x) AS cx, sum(id) AS s, avg(id) AS a, min(v) AS mn, max(x) AS mx, percentile(x, 0.9) AS pe FROM obs GROUP BY k ORDER BY k",
		"CROSS TENANT SELECT approx_count_distinct(v) AS d, approx_count_distinct(tn) AS t, approx_percentile(id, 0.25) AS p FROM obs",
		"CROSS TENANT SELECT k, approx_count_distinct(v) FILTER (WHERE x > 1) AS d, approx_percentile(x, 0.75) FILTER (WHERE k = 1) AS p FROM obs WHERE id > 100 GROUP BY k ORDER BY k",
		"CROSS TENANT SELECT approx_count_distinct(v) AS d, approx_percentile(x, 0.5) AS p FROM obs WHERE x > 1000000",
		"CROSS TENANT SELECT count(*) AS c, approx_count_distinct(v) AS d, sum(id) AS s FROM obs WHERE tn = '" + one + "'",
		"CROSS TENANT SELECT count(*) AS c, max(v) AS m FROM obs WHERE tn = '" + one + "' AND id = 1651",
	} {
		assertSameQuery(t, e, sql)
	}
	res := assertSameQuery(t, e, "CROSS TENANT SELECT count(*) AS c FROM obs WHERE tn = '"+one+"'")
	if got := res.Rows[0][0].AsInt64(); got != 150 {
		t.Fatalf("the tenant %s has %d rows, want 150", one, got)
	}
}

// The statement memory of a Group that runs on each Data Shard apart counts
// the groups and the sketches after the merge: a CROSS TENANT query that
// holds exactly the limit runs on the Data Shards and on one store, and with
// one byte more fails on both with SIZE_LIMIT_EXCEEDED and the limit
// statement_memory.
func TestCrossTenantSketchesCountTheMergedSketches(t *testing.T) {
	e := newMultiEnv(t)
	_, n := populateObs(e, 150)
	var h sketch.HLL
	var p sketch.Percentile
	for id := 1; id <= n; id++ {
		v, x := obsValue(id)
		h.Add(types.StringValue(v))
		if x != "NULL" {
			var f float64
			if _, err := fmt.Sscan(x, &f); err != nil {
				t.Fatal(err)
			}
			p.Add(f)
		}
	}
	if h.Sparse() {
		t.Fatal("the sketch of all the rows is sparse")
	}
	need := account.GroupMemorySize(nil, 2, 0) + h.KeptBytes() + p.KeptBytes()
	const sql = "CROSS TENANT SELECT approx_count_distinct(v) AS d, approx_percentile(x, 0.5) AS p FROM obs"
	e.query.held, e.ref.held = account.MemoryMax-need, account.MemoryMax-need
	assertSameQuery(t, e, sql)
	e.query.held, e.ref.held = account.MemoryMax-need+1, account.MemoryMax-need+1
	for _, pair := range []struct {
		name string
		p    *Processor
	}{{"multi", e.query}, {"ref", e.ref}} {
		_, err := runQueryResult(t.Context(), pair.p, tenant.Key{}, sql)
		wantLimit(t, pair.name+" at the limit and 1 byte", err, reasons.SizeLimitExceeded, "statement_memory")
	}
}

// Each view of ShardViews reads the keys of the tenants of its shard alone:
// a scan of the range of one tenant, a reverse scan of it, and a read of one
// key give the rows of the tenant on the view of its shard, and nothing on
// the other views. A scan of all the tenants gives each view the rows of its
// shard, and the views together each row once.
func TestShardViewsReadTheKeysOfTheirShardAlone(t *testing.T) {
	e := newMultiEnv(t)
	byShard, n := populateObs(e, 4)
	typeID := tkStringID(t, e.query)
	byID := map[ids.ShardID]*shardSnap{}
	var snaps []*shardSnap
	for _, sh := range e.router.DataShards() {
		sn, err := openShardSnapshot(t.Context(), sh)
		if err != nil {
			t.Fatal(err)
		}
		defer sn.closeView(errQueryEnded)
		byID[sh.ID()] = sn
		snaps = append(snaps, sn)
	}
	var tableID uint64
	err := snaps[0].read(func(v View) error {
		return v.Scan(keys.TableRow.Tag(), keys.TableRow.End(), func(key, _ []byte) error {
			_, tableID, _ = keyspace.GroupID(key)
			return errChunkFull
		})
	})
	if err != nil && !errors.Is(err, errChunkFull) || tableID == 0 {
		t.Fatalf("find the table obs: %v", err)
	}
	mv := &MultiView{
		router: e.router, ctx: t.Context(), cross: true, byID: byID, dataShards: snaps, all: snaps,
		tableType: map[catalog.ObjectID]ids.TenantTypeID{catalog.ObjectID(tableID): ids.TenantTypeID(typeID)},
		acct:      account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }),
	}
	views := mv.ShardViews()
	if len(views) != len(snaps) {
		t.Fatalf("ShardViews gives %d views, want %d", len(views), len(snaps))
	}
	count := func(scan func(lower, upper []byte, fn func(key, value []byte) error) error, span keyspace.Span) (int, [][]byte) {
		var got [][]byte
		if err := scan(span.Start, span.End, func(key, _ []byte) error {
			got = append(got, slices.Clone(key))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return len(got), got
	}
	all, err := tablekey.TableRowSpan(ids.ObjectID(tableID), keyspace.AllTenants())
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, sid := range shardmap.DefaultDataShardIDs() {
		tn := byShard[sid][0]
		span, err := tablekey.TableRowSpan(ids.ObjectID(tableID), keyspace.ForTenant(ids.TenantTypeID(typeID), tn).Scope())
		if err != nil {
			t.Fatal(err)
		}
		for i, v := range views {
			own := snaps[i].id == sid
			fwd := v.Txn.(*MultiView)
			got, rows := count(func(lower, upper []byte, fn func(key, value []byte) error) error {
				return fwd.Scan(nil, lower, upper, fn)
			}, span)
			rev, _ := count(func(lower, upper []byte, fn func(key, value []byte) error) error {
				return fwd.ScanReverse(nil, lower, upper, fn)
			}, span)
			if want := map[bool]int{true: 4, false: 0}[own]; got != want || rev != want {
				t.Fatalf("the view of %s reads %d and %d rows of the tenant %s of %s, want %d", snaps[i].id, got, rev, tn, sid, want)
			}
			if own {
				if _, found, err := fwd.Get(nil, rows[0]); err != nil || !found {
					t.Fatalf("the view of %s does not read a row of its tenant: %v", sid, err)
				}
				for j, other := range views {
					if j == i {
						continue
					}
					if _, found, err := other.Txn.Get(nil, rows[0]); err != nil || found {
						t.Fatalf("the view of %s reads a row of the shard %s: %t, %v", snaps[j].id, sid, found, err)
					}
				}
			}
		}
	}
	for i, v := range views {
		got, _ := count(func(lower, upper []byte, fn func(key, value []byte) error) error {
			return v.Txn.Scan(nil, lower, upper, fn)
		}, all)
		if got != 12 {
			t.Fatalf("the view of %s reads %d rows of all the tenants, want 12", snaps[i].id, got)
		}
		total += got
	}
	if total != n {
		t.Fatalf("the views read %d rows together, want %d", total, n)
	}
	single := &MultiView{router: e.router, ctx: t.Context(), cross: true, byID: byID, dataShards: snaps[:1], all: snaps[:1]}
	if single.ShardViews() != nil || (&MultiView{dataShards: snaps}).ShardViews() != nil {
		t.Fatal("a view of one Data Shard, or of a query that is not CROSS TENANT, gives views")
	}
}

// The keys of the columnar watermark and of the columnar marks of a tenant
// are on the Data Shard of the tenant, as its rows: a read of one key goes
// to that shard, and the range of the keys of one tenant is in one shard.
func TestColumnarKeysOfATenantRouteToItsShard(t *testing.T) {
	e := newMultiEnv(t)
	typeID := uint64(7)
	byID := map[ids.ShardID]*shardSnap{}
	for _, sh := range e.router.DataShards() {
		byID[sh.ID()] = &shardSnap{id: sh.ID(), shard: sh}
	}
	mv := &MultiView{router: e.router, byID: byID, tableType: map[catalog.ObjectID]ids.TenantTypeID{9: ids.TenantTypeID(typeID)}}
	for _, tn := range []string{"a", "tn_0001", "tn_0042"} {
		kt := keyspace.ForTenant(ids.TenantTypeID(typeID), tn)
		sh, err := e.router.ShardForTenant(ids.TenantTypeID(typeID), tn)
		if err != nil {
			t.Fatal(err)
		}
		w, _ := tablekey.ColumnarWatermarkKey(9, kt)
		m, _ := tablekey.ColumnarMarkKey(9, kt, 3)
		for _, key := range [][]byte{w, m} {
			if sn, err := mv.shardForKey(key); err != nil || sn != byID[sh.ID()] {
				t.Fatalf("the key %x of the tenant %s goes to %v (%v), want %s", key, tn, sn, err, sh.ID())
			}
		}
		ws, _ := tablekey.ColumnarWatermarkSpan(9, kt.Scope())
		ms, _ := tablekey.ColumnarMarkSpan(9, kt.Scope())
		for k, span := range map[keys.Kind]keyspace.Span{keys.ColumnarWatermark: ws, keys.ColumnarMark: ms} {
			if got, single := singleTenantRange(k, span.Start, span.End, ids.TenantTypeID(typeID)); !single || got != kt {
				t.Fatalf("the range of the %s keys of the tenant %s is in the tenant: %t", k.Name(), tn, single)
			}
		}
	}
}
