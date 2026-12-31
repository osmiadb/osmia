package check

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// TestBackfillDefaultNowIsBoundedByTheCommitStamp checks that apply bounds
// the DEFAULT NOW() of a column backfill chunk by the commit stamp of its
// entry, not by its date, which is earlier when the wall clock stepped
// backward before the commit.
func TestBackfillDefaultNowIsBoundedByTheCommitStamp(t *testing.T) {
	stamp := time.Unix(1_000_000, 0).UTC()
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	run := func(t *testing.T, now time.Time) []history.Violation {
		t.Helper()
		c, err := CheckRunTransactions(nil, nil, nil, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
		must(t, err)
		base := &catalog.Table{
			ID: 40, KeyVersion: catalog.KeyVersion1, MaxColumnID: 1, MaxConstraintID: 1,
			Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}},
			PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
		}
		jid, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000260")
		must(t, err)
		def, err := catalog.BeginOnlineDDL(base, jid, catalog.StartBackfillColumn{Column: catalog.Column{
			Name: "d", Type: types.Of(types.Timestamp), Default: &catalog.Expression{SQL: "NOW()"},
		}})
		must(t, err)
		if hdr, ok := def.PendingHeader(jid); ok && hdr.Stage == catalog.StageDeleteOnly {
			def, err = catalog.PromoteToWriteOnly(def, jid)
			must(t, err)
		}
		desc := func(d catalog.Descriptor) []byte {
			b, err := catalog.EncodeDescriptor(d)
			must(t, err)
			return b
		}
		name, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: base.ID})
		must(t, err)
		rk, rv, err := (codec.Table{Def: base}).EncodeRow([]types.Value{types.Int64Value(1)})
		must(t, err)
		job, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
			ID: jid, Statement: "START JOB ALTER TABLE t ADD COLUMN d TIMESTAMP DEFAULT NOW()",
			Status: jobfmt.StatusRunning{}, StartedAt: 100, StopSeq: 0, ProcessedRows: 0,
			Owner: jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec:  jobfmt.DDLJobSpec{NamespaceID: catalog.PublicID, TableID: base.ID, CatalogVersion: 1},
		})
		must(t, err)
		counter, err := tablekey.RowIdCounterKey(base.ID, keyspace.NoTenant())
		must(t, err)
		apply := func(lsn logentry.LSN, shard ids.ShardID, muts ...logentry.Mutation) {
			t.Helper()
			ch, err := c.model.Decode(logentry.Entry{LSN: lsn, CatalogVersion: 2, LeaderTime: ids.StampOf(time.Unix(int64(lsn), 0)), Mutations: muts})
			must(t, err)
			// The bound of the row IDs of the chunk comes from the
			// counters of the entries before it.
			c.tables.CheckRowIDs(c.modelView(), &c.findings, lsn, tablecheck.RowIDChanges{Tables: ch.Tables, RowIDCounters: ch.RowIDCounters})
			must(t, c.model.ApplyOnShard(opt.Some(shard), lsn, ch, nil))
		}
		apply(1, shardmap.GlobalID,
			logentry.TablePut{Key: catalog.DescriptorKey(base.ID), Value: desc(base)},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "t"), Value: name},
			logentry.TablePut{Key: rk, Value: codec.PrependRowID(rv, 1)},
			logentry.TablePut{Key: counter, Value: encodeRowIDCounterFixture(t, 1)})
		apply(2, shardmap.MetaID,
			logentry.TablePut{Key: catalog.DescriptorKey(def.ID), Value: desc(def)},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: job})
		ts, ok := timeval.TimestampFromMicros(now.UnixMicro())
		if !ok {
			t.Fatalf("%s is out of range", now)
		}
		newKey, newRow, err := (codec.Table{Def: def}).EncodeRow([]types.Value{types.Int64Value(1), types.TimestampValue(ts)})
		must(t, err)
		prog, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{JobID: jid, StopSeq: 0, ProcessedRows: 1, Cursor: jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1}})
		must(t, err)
		e := logentry.Entry{
			LSN: 3, CatalogVersion: 2,
			LeaderTime: ids.StampOf(stamp),
			Date:       opt.Some(ids.EpochMicros(stamp.Add(-40 * time.Hour).UnixMicro())),
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: newKey, Value: codec.PrependRowID(newRow, 1)},
				logentry.TablePut{Key: keyspace.JobProgressKey(0, 0, jid), Value: prog},
			},
		}
		ch, err := c.model.Decode(e)
		must(t, err)
		before := len(c.Violations())
		must(t, c.apply(txmodel.DecodedCommit{Commit: history.Commit{LSN: 3}, Entry: e, Ch: ch, Markers: nil, Sync: false}, nil))
		return c.Violations()[before:]
	}
	if got := run(t, stamp); len(got) != 0 {
		t.Fatalf("NOW() at the commit stamp with an earlier entry date reported %v, want none", got)
	}
	got := run(t, stamp.Add(time.Microsecond))
	if len(got) != 1 || got[0].Invariant != "TX-7" {
		t.Fatalf("NOW() after the commit stamp reported %v, want a single violation of TX-7", got)
	}
}
