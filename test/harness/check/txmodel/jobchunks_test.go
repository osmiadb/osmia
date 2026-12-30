package txmodel

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

const chunkTableID ids.ObjectID = 40

var chunkLeaderTime = time.Unix(100, 0).UTC()

// chunkBase is a table of an id and the column v, with no tenant column.
func chunkBase() *catalog.Table {
	return &catalog.Table{
		ID: chunkTableID, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: types.Of(types.Int64)},
			{ID: 2, Name: "v", Type: types.Of(types.Int64)},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
}

func intRows(vs ...int64) [][]types.Value {
	var out [][]types.Value
	for i, v := range vs {
		out = append(out, []types.Value{types.Int64Value(int64(i + 1)), types.Int64Value(v)})
	}
	return out
}

// chunkScene is a model in which the job of start is registered at LSN 2 on a
// table with rows, written at LSN 1.
type chunkScene struct {
	t     *testing.T
	m     *Model
	jid   ids.JobID
	def   *catalog.Table
	rks   [][]byte
	rvs   [][]byte
	lsn   logentry.LSN
	progK []byte
}

func newChunkScene(t *testing.T, base *catalog.Table, start catalog.OnlineDDLStart, rows ...[]types.Value) *chunkScene {
	t.Helper()
	jid, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000260")
	if err != nil {
		t.Fatal(err)
	}
	def, err := catalog.BeginOnlineDDL(base, jid, start)
	if err != nil {
		t.Fatal(err)
	}
	if hdr, ok := def.PendingHeader(jid); ok && hdr.Stage == catalog.StageDeleteOnly {
		if def, err = catalog.PromoteToWriteOnly(def, jid); err != nil {
			t.Fatal(err)
		}
	}
	m, rks, rvs := seedBaseModel(t, base, rows...)
	s := &chunkScene{t: t, m: m, jid: jid, def: def, rks: rks, rvs: rvs, lsn: 1, progK: keyspace.JobProgressKey(0, 0, jid)}
	s.apply(shardmap.MetaID,
		logentry.TablePut{Key: catalog.DescriptorKey(def.ID), Value: mustEncodeDesc(t, def)},
		logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, makeJobRec(jid, def.ID, jobfmt.StatusRunning{}, 0, 0))},
	)
	return s
}

func (s *chunkScene) apply(shard ids.ShardID, muts ...logentry.Mutation) {
	s.t.Helper()
	s.lsn++
	ch, err := s.m.Decode(logentry.Entry{LSN: s.lsn, CatalogVersion: 2, LeaderTime: ids.StampOf(chunkLeaderTime), Mutations: muts})
	if err != nil {
		s.t.Fatal(err)
	}
	if err := s.m.ApplyOnShard(opt.Some(shard), s.lsn, ch, nil); err != nil {
		s.t.Fatal(err)
	}
}

// after returns the progress of a chunk that ends at the row i.
func (s *chunkScene) after(i int, processed uint64) logentry.TablePut {
	s.t.Helper()
	_, _, pk, err := tablekey.DecodeTableRowPrefix(s.rks[i], 0)
	if err != nil {
		s.t.Fatal(err)
	}
	return s.progress(jobfmt.CursorAfterRow{TenantID: opt.None[string](), PrimaryKey: pk}, processed)
}

// done returns the progress of the last chunk of a shard.
func (s *chunkScene) done(processed uint64) logentry.TablePut {
	s.t.Helper()
	return s.progress(jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1}, processed)
}

func (s *chunkScene) progress(cur jobfmt.ProgressCursor, processed uint64) logentry.TablePut {
	s.t.Helper()
	return logentry.TablePut{Key: s.progK, Value: mustEncodeProg(s.t, jobfmt.JobProgress{JobID: s.jid, StopSeq: 0, ProcessedRows: processed, Cursor: cur})}
}

// row returns the write of a row of the pending definition with values.
func (s *chunkScene) row(values ...types.Value) logentry.TablePut {
	s.t.Helper()
	// The row can hold a NULL that the definition does not allow.
	def := s.def.Clone()
	for i, v := range values {
		if !v.IsNull() || def.Columns[i].Type.Nullable() {
			continue
		}
		nt, err := types.NullableOf(def.Columns[i].Type)
		if err != nil {
			s.t.Fatal(err)
		}
		def.Columns[i].Type = nt
	}
	key, val, err := (codec.Table{Def: def}).EncodeRow(values)
	if err != nil {
		s.t.Fatal(err)
	}
	return logentry.TablePut{Key: key, Value: val}
}

// check returns the violations of a chunk of muts on shard, with their
// arguments applied.
func (s *chunkScene) check(shard ids.ShardID, muts ...logentry.Mutation) []string {
	s.t.Helper()
	ch, err := s.m.Decode(logentry.Entry{LSN: s.lsn + 1, CatalogVersion: 2, LeaderTime: ids.StampOf(chunkLeaderTime), Mutations: muts})
	if err != nil {
		s.t.Fatal(err)
	}
	jc, ok := ClassifyJobCommit(s.m, opt.Some(shard), opt.Some(ids.StampOf(chunkLeaderTime)), ch)
	if !ok {
		s.t.Fatalf("ClassifyJobCommit refused the chunk on shard %q", shard)
	}
	var got []string
	CheckJobCommit(s.m, opt.Some(shard), jc, ch, func(inv, format string, args ...any) {
		got = append(got, inv+": "+fmt.Sprintf(format, args...))
	})
	return got
}

func requireClean(t *testing.T, vs []string) {
	t.Helper()
	if len(vs) != 0 {
		t.Fatalf("violations = %q, want none", vs)
	}
}

// requireOnly fails unless vs has violations and each of them contains want,
// so a test fails when the guard that gives want is gone.
func requireOnly(t *testing.T, vs []string, want string) {
	t.Helper()
	if len(vs) == 0 {
		t.Fatalf("no violation, want %q", want)
	}
	for _, v := range vs {
		if !strings.Contains(v, want) {
			t.Fatalf("violation %q, want only %q", v, want)
		}
	}
}

func TestChunkWritesStayInTheCursorRange(t *testing.T) {
	const outside = "outside its cursor range"

	t.Run("add column", func(t *testing.T) {
		s := newChunkScene(t, chunkBase(), catalog.StartBackfillColumn{Column: catalog.Column{
			Name: "d", Type: types.Of(types.Int64), Default: &catalog.Expression{SQL: "42"},
		}}, intRows(5, 6, 7)...)
		row := func(i int) logentry.TablePut {
			return s.row(types.Int64Value(int64(i+1)), types.Int64Value(int64(i+5)), types.Int64Value(42))
		}
		requireClean(t, s.check(shardmap.GlobalID, row(0), row(1), s.after(1, 2)))
		requireOnly(t, s.check(shardmap.GlobalID, row(0), row(1), row(2), s.after(1, 2)), outside)
	})

	t.Run("unique", func(t *testing.T) {
		s := newChunkScene(t, chunkBase(), catalog.StartAddUnique{Name: "uq", Columns: []catalog.ColumnID{2}, KeyVersion: catalog.NewEntryKeyVersion}, intRows(5, 6, 7)...)
		entry := func(i int) logentry.TablePut {
			uks, err := (codec.Table{Def: s.def}).UniqueKeys([]types.Value{types.Int64Value(int64(i + 1)), types.Int64Value(int64(i + 5))})
			if err != nil {
				t.Fatal(err)
			}
			return logentry.TablePut{Key: uks[0], Value: nil}
		}
		requireClean(t, s.check(shardmap.GlobalID, entry(0), entry(1), s.after(1, 2)))
		requireOnly(t, s.check(shardmap.GlobalID, entry(0), entry(1), entry(2), s.after(1, 2)), "unexpected or unrelated entry")
	})

	t.Run("index", func(t *testing.T) {
		// The rows 1 to 3 have one value, so they share one forward chunk.
		s := newChunkScene(t, chunkBase(), catalog.StartAddIndex{Column: 2, KeyVersion: catalog.NewEntryKeyVersion}, intRows(5, 5, 5)...)
		// A table that is not SHARED gives its rows their IDs on the write.
		for i, rk := range s.rks {
			s.m.rows[chunkTableID][string(rk)] = StoredRow{Key: s.m.rows[chunkTableID][string(rk)].Key, Values: s.m.rows[chunkTableID][string(rk)].Values, RowID: uint64(i + 1)}
		}
		entries := func(rows []int, bits ...int) []logentry.Mutation {
			spec, err := codec.BitmapIndexByID(s.def, s.def.Indexes[0].ID)
			if err != nil {
				t.Fatal(err)
			}
			enc, err := spec.Encode([]types.Value{types.Int64Value(1), types.Int64Value(5)})
			if err != nil {
				t.Fatal(err)
			}
			var bm bitmap.Chunk
			for _, i := range bits {
				bm.Set(tablekey.BitmapChunkOffset(ids.RowID(i + 1)))
			}
			fk, err := tablekey.BitmapForwardKeyEncoded(chunkTableID, s.def.Indexes[0].ID, keyspace.NoTenant(), enc.FwdVals[0], tablekey.BitmapChunkID(1))
			if err != nil {
				t.Fatal(err)
			}
			out := []logentry.Mutation{logentry.TablePut{Key: fk, Value: bm.Encode()}}
			for _, i := range rows {
				rk, err := tablekey.BitmapReverseKey(chunkTableID, s.def.Indexes[0].ID, keyspace.NoTenant(), ids.RowID(i+1))
				if err != nil {
					t.Fatal(err)
				}
				out = append(out, logentry.TablePut{Key: rk, Value: enc.RevVal})
			}
			return out
		}
		first := append(entries([]int{0, 1}, 0, 1), s.after(1, 2))
		requireClean(t, s.check(shardmap.GlobalID, first...))
		requireOnly(t, s.check(shardmap.GlobalID, append(entries([]int{0, 1}, 0, 1, 2), s.after(1, 2))...), "set unrelated bit")
		requireOnly(t, s.check(shardmap.GlobalID, append(entries([]int{0, 1, 2}, 0, 1), s.after(1, 2))...), "unrelated index entry")
		// The next chunk keeps the bits of the previous one.
		s.apply(shardmap.GlobalID, first...)
		requireClean(t, s.check(shardmap.GlobalID, append(entries([]int{2}, 0, 1, 2), s.done(3))...))
	})
}

func TestSharedIndexChunkRowRewrites(t *testing.T) {
	base := chunkBase()
	base.Shared = true
	s := newChunkScene(t, base, catalog.StartAddIndex{Column: 2, KeyVersion: catalog.NewEntryKeyVersion}, intRows(5, 5, 5)...)
	ix := s.def.Indexes[0].ID
	spec, err := codec.BitmapIndexByID(s.def, ix)
	if err != nil {
		t.Fatal(err)
	}
	enc, err := spec.Encode([]types.Value{types.Int64Value(1), types.Int64Value(5)})
	if err != nil {
		t.Fatal(err)
	}
	// rewrite returns the write that gives the row id the row ID id.
	rewrite := func(id int64) logentry.TablePut {
		put := s.row(types.Int64Value(id), types.Int64Value(5))
		put.Value = codec.PrependRowID(put.Value, ids.RowID(id))
		return put
	}

	// The chunk backfills the rows 1 and 2.
	var chunk []logentry.Mutation
	var bm bitmap.Chunk
	for i := range 2 {
		id := ids.RowID(i + 1)
		bm.Set(tablekey.BitmapChunkOffset(id))
		_, _, pk, err := tablekey.DecodeTableRowPrefix(s.rks[i], 0)
		if err != nil {
			t.Fatal(err)
		}
		mk, err := tablekey.RowIdMapKey(chunkTableID, keyspace.NoTenant(), id)
		if err != nil {
			t.Fatal(err)
		}
		rev, err := tablekey.BitmapReverseKey(chunkTableID, ix, keyspace.NoTenant(), id)
		if err != nil {
			t.Fatal(err)
		}
		chunk = append(chunk, rewrite(int64(i+1)),
			logentry.TablePut{Key: mk, Value: pk},
			logentry.TablePut{Key: rev, Value: enc.RevVal})
	}
	fwd, err := tablekey.BitmapForwardKeyEncoded(chunkTableID, ix, keyspace.NoTenant(), enc.FwdVals[0], tablekey.BitmapChunkID(1))
	if err != nil {
		t.Fatal(err)
	}
	chunk = append(chunk, logentry.TablePut{Key: fwd, Value: bm.Encode()}, s.after(1, 2))
	requireClean(t, s.check(shardmap.GlobalID, chunk...))

	requireViolation := func(t *testing.T, extra logentry.TablePut, format string) {
		t.Helper()
		got := s.check(shardmap.GlobalID, append(slices.Clone(chunk), extra)...)
		want := []string{fmt.Sprintf(format, chunkTableID, extra.Key)}
		if !slices.Equal(got, want) {
			t.Fatalf("violations = %q, want %q", got, want)
		}
	}
	t.Run("existing row outside the cursor range", func(t *testing.T) {
		requireViolation(t, rewrite(3), "TX-2: index backfill chunk on table %d rewrites row %x outside its cursor range")
	})
	t.Run("non-existent row", func(t *testing.T) {
		requireViolation(t, rewrite(4), "TX-2: index backfill chunk on SHARED table %d inserts non-existent row %x")
	})
}

func TestChunkOwnerShardAndProcessedRows(t *testing.T) {
	start := catalog.StartAddCheck{Name: "ck", Condition: catalog.Expression{SQL: "v >= 0"}}

	t.Run("owner shard", func(t *testing.T) {
		s := newChunkScene(t, chunkBase(), start, intRows(5)...)
		requireClean(t, s.check(shardmap.GlobalID, s.done(1)))
		requireOnly(t, s.check(shardmap.DataShardID(1), s.done(1)), "non-owner shard")

		tenanted := &catalog.Table{ID: chunkTableID}
		tenanted.TenantColumn, tenanted.TenantType = 2, 7
		for shard, owns := range map[ids.ShardID]bool{shardmap.DataShardID(1): true, shardmap.GlobalID: false, shardmap.MetaID: false} {
			n := 0
			checkChunkOwnerShard(opt.Some(shard), tenanted, s.jid, func(string, string, ...any) { n++ })
			if (n == 0) != owns {
				t.Fatalf("tenant table on shard %q: %d violations, owner %v", shard, n, owns)
			}
		}
	})

	t.Run("processed rows", func(t *testing.T) {
		const want = "has processed_rows"
		s := newChunkScene(t, chunkBase(), start, intRows(5)...)
		requireClean(t, s.check(shardmap.GlobalID, s.done(1)))
		requireOnly(t, s.check(shardmap.GlobalID, s.done(999)), want)
		requireOnly(t, s.check(shardmap.GlobalID, s.done(0)), want)
	})

	t.Run("processed rows after a chunk", func(t *testing.T) {
		const want = "has processed_rows"
		s := newChunkScene(t, chunkBase(), start, intRows(5, 6, 7)...)
		s.apply(shardmap.GlobalID, s.after(1, 2))
		requireClean(t, s.check(shardmap.GlobalID, s.done(3)))
		requireOnly(t, s.check(shardmap.GlobalID, s.done(2)), want)
		requireOnly(t, s.check(shardmap.GlobalID, s.done(4)), want)
		// The snapshot of the next chunk can miss a row written after the
		// previous chunk, so the row counts or does not.
		key, val, err := (codec.Table{Def: chunkBase()}).EncodeRow([]types.Value{types.Int64Value(4), types.Int64Value(8)})
		if err != nil {
			t.Fatal(err)
		}
		s.apply(shardmap.GlobalID, logentry.TablePut{Key: key, Value: val})
		requireClean(t, s.check(shardmap.GlobalID, s.done(3)))
		requireClean(t, s.check(shardmap.GlobalID, s.done(4)))
		requireOnly(t, s.check(shardmap.GlobalID, s.done(5)), want)
		requireOnly(t, s.check(shardmap.GlobalID, s.done(2)), want)
	})
}

func TestChunkValidationGuards(t *testing.T) {
	t.Run("link", func(t *testing.T) {
		const targetID ids.ObjectID = 41
		target := chunkBase()
		target.ID = targetID
		source := chunkBase()
		source.MaxIndexID = 1
		source.Indexes = []catalog.Index{{ID: 1, Column: 2, KeyVersion: catalog.KeyVersion1}}
		s := newChunkScene(t, source, catalog.StartAddLink{Link: catalog.Link{
			Name: "lnk", Columns: []catalog.ColumnID{2}, TargetTable: targetID, TargetSchema: "public", TargetName: "u", Enforced: true,
		}}, intRows(1, 9)...)
		s.apply(shardmap.MetaID, logentry.TablePut{Key: catalog.DescriptorKey(targetID), Value: mustEncodeDesc(t, target)})
		key, val, err := (codec.Table{Def: target}).EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(0)})
		if err != nil {
			t.Fatal(err)
		}
		s.apply(shardmap.GlobalID, logentry.TablePut{Key: key, Value: val})
		requireClean(t, s.check(shardmap.GlobalID, s.after(0, 1)))
		requireOnly(t, s.check(shardmap.GlobalID, s.done(2)), "violating link")
	})

	nullableBase := func(k types.Type) *catalog.Table {
		nt, err := types.NullableOf(k)
		if err != nil {
			t.Fatal(err)
		}
		base := chunkBase()
		base.Columns[1].Type = nt
		return base
	}

	t.Run("not null", func(t *testing.T) {
		s := newChunkScene(t, nullableBase(types.Of(types.Int64)), catalog.StartSetNotNull{Column: 2},
			[]types.Value{types.Int64Value(1), types.Int64Value(5)},
			[]types.Value{types.Int64Value(2), types.Null()})
		requireClean(t, s.check(shardmap.GlobalID, s.after(0, 1)))
		requireOnly(t, s.check(shardmap.GlobalID, s.done(2)), "in NOT NULL column")
	})

	t.Run("tenant type", func(t *testing.T) {
		s := newChunkScene(t, nullableBase(types.Of(types.String)), catalog.StartSetColumnTenantType{
			Column: 2, TenantTypeID: 77, Schema: "public", Name: "tt", NullChange: catalog.TenantNullForbid,
		},
			[]types.Value{types.Int64Value(1), types.StringValue("a")},
			[]types.Value{types.Int64Value(2), types.Null()})
		requireClean(t, s.check(shardmap.GlobalID, s.after(0, 1)))
		requireOnly(t, s.check(shardmap.GlobalID, s.done(2)), "with NULL in column")
	})

	t.Run("validation only", func(t *testing.T) {
		s := newChunkScene(t, chunkBase(), catalog.StartAddCheck{Name: "ck", Condition: catalog.Expression{SQL: "v >= 0"}}, intRows(5)...)
		requireOnly(t, s.check(shardmap.GlobalID, s.row(types.Int64Value(1), types.Int64Value(5)), s.done(1)), "modified data, index, or counter keys")
	})
}

func TestChunkColumnValueGuards(t *testing.T) {
	uuidOf := func(text string) types.Value {
		u, err := uuidvalue.Parse(text)
		if err != nil {
			t.Fatal(err)
		}
		return types.UUIDValue(u)
	}
	ts := func(at time.Time) types.Value {
		v, ok := timeval.TimestampFromMicros(at.UnixMicro())
		if !ok {
			t.Fatalf("%s is out of range", at)
		}
		return types.TimestampValue(v)
	}
	for _, tc := range []struct {
		name      string
		col       catalog.Column
		good, bad types.Value
		want      string
	}{
		{
			name: "generated",
			col:  catalog.Column{Name: "g", Type: types.Of(types.Int64), Generated: &catalog.Expression{SQL: "v + 1"}},
			good: types.Int64Value(6), bad: types.Int64Value(7),
			want: "for generated column",
		},
		{
			name: "uuidv7",
			col:  catalog.Column{Name: "u", Type: types.Of(types.UUID), Default: &catalog.Expression{SQL: "uuidv7()"}},
			good: uuidOf("019512ef-0000-7000-8000-000000000001"), bad: uuidOf("019512ef-0000-4000-8000-000000000001"),
			want: "invalid UUIDv7",
		},
		{
			name: "now",
			col:  catalog.Column{Name: "n", Type: types.Of(types.Timestamp), Default: &catalog.Expression{SQL: "now()"}},
			good: ts(chunkLeaderTime), bad: ts(chunkLeaderTime.Add(time.Microsecond)),
			want: "future timestamp",
		},
		{
			name: "auto increment",
			col:  catalog.Column{Name: "a", Type: types.Of(types.Int64), AutoIncrement: true},
			good: types.Int64Value(1), bad: types.Null(),
			want: "wrote NULL for AUTO_INCREMENT",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newChunkScene(t, chunkBase(), catalog.StartBackfillColumn{Column: tc.col}, intRows(5)...)
			row := func(v types.Value) logentry.TablePut {
				return s.row(types.Int64Value(1), types.Int64Value(5), v)
			}
			requireClean(t, s.check(shardmap.GlobalID, row(tc.good), s.done(1)))
			requireOnly(t, s.check(shardmap.GlobalID, row(tc.bad), s.done(1)), tc.want)
		})
	}

	t.Run("non-target column", func(t *testing.T) {
		s := newChunkScene(t, chunkBase(), catalog.StartBackfillColumn{Column: catalog.Column{
			Name: "d", Type: types.Of(types.Int64), Default: &catalog.Expression{SQL: "42"},
		}}, intRows(5)...)
		requireOnly(t, s.check(shardmap.GlobalID, s.row(types.Int64Value(1), types.Int64Value(6), types.Int64Value(42)), s.done(1)), "altered non-target column")
	})
}

func TestChunkCursorDoesNotMoveBackwards(t *testing.T) {
	s := newChunkScene(t, chunkBase(), catalog.StartAddCheck{Name: "ck", Condition: catalog.Expression{SQL: "v >= 0"}}, intRows(5, 6, 7)...)
	s.apply(shardmap.GlobalID, s.after(1, 2))
	requireOnly(t, s.check(shardmap.GlobalID, s.after(0, 2)), "moved cursor backwards")
}

func TestJobRecordImmutableFields(t *testing.T) {
	s := newChunkScene(t, chunkBase(), catalog.StartAddCheck{Name: "ck", Condition: catalog.Expression{SQL: "v >= 0"}}, intRows(5)...)
	const want = "changed an immutable field"
	aborted, _, err := catalog.AbortOnlineDDL(s.def, s.jid, nil)
	if err != nil {
		t.Fatal(err)
	}
	paused, err := catalog.SetPendingDDLPaused(s.def, s.jid, true)
	if err != nil {
		t.Fatal(err)
	}
	finalized, _, err := catalog.FinalizeOnlineDDL(s.def, s.jid, nil)
	if err != nil {
		t.Fatal(err)
	}
	jobPut := func(status jobfmt.JobStatus, stopSeq uint64, edit func(*jobfmt.JobRecord)) logentry.TablePut {
		rec := makeJobRec(s.jid, chunkTableID, status, stopSeq, 0)
		edit(&rec)
		return logentry.TablePut{Key: keyspace.JobKey(s.jid), Value: mustEncodeJob(t, rec)}
	}
	descPut := func(def *catalog.Table) logentry.TablePut {
		return logentry.TablePut{Key: catalog.DescriptorKey(chunkTableID), Value: mustEncodeDesc(t, def)}
	}
	edits := map[string]func(*jobfmt.JobRecord){
		"statement":  func(r *jobfmt.JobRecord) { r.Statement = "START JOB ALTER TABLE t ADD INDEX (id)" },
		"started at": func(r *jobfmt.JobRecord) { r.StartedAt++ },
		"owner": func(r *jobfmt.JobRecord) {
			r.Owner.Roles = []jobfmt.JobRole{{ID: opt.None[ids.ObjectID](), Name: "admin"}}
		},
		"table": func(r *jobfmt.JobRecord) {
			r.Spec = jobfmt.DDLJobSpec{NamespaceID: catalog.PublicID, TableID: 999, CatalogVersion: 1}
		},
	}
	shapes := map[string]func(edit func(*jobfmt.JobRecord)) []logentry.Mutation{
		"progress": func(edit func(*jobfmt.JobRecord)) []logentry.Mutation {
			return []logentry.Mutation{jobPut(jobfmt.StatusRunning{}, 0, edit)}
		},
		"pause": func(edit func(*jobfmt.JobRecord)) []logentry.Mutation {
			return []logentry.Mutation{descPut(paused), jobPut(jobfmt.StatusPaused{}, 1, edit)}
		},
		"kill": func(edit func(*jobfmt.JobRecord)) []logentry.Mutation {
			return []logentry.Mutation{descPut(aborted), jobPut(jobfmt.StatusKilled{FinishedAt: 500}, 1, edit)}
		},
		"finalize": func(edit func(*jobfmt.JobRecord)) []logentry.Mutation {
			return []logentry.Mutation{descPut(finalized), jobPut(jobfmt.StatusSucceeded{FinishedAt: 500}, 0, edit)}
		},
		"fail": func(edit func(*jobfmt.JobRecord)) []logentry.Mutation {
			return []logentry.Mutation{descPut(aborted), jobPut(jobfmt.StatusFailed{
				FinishedAt:   opt.Some(ids.EpochMicros(500)),
				Failure:      jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "check"},
				FailedTenant: opt.None[jobfmt.JobTenantRef](),
			}, 0, edit)}
		},
	}
	for shape, muts := range shapes {
		t.Run(shape, func(t *testing.T) {
			requireClean(t, s.check(shardmap.MetaID, muts(func(*jobfmt.JobRecord) {})...))
			for name, edit := range edits {
				vs := s.check(shardmap.MetaID, muts(edit)...)
				t.Log(name, vs)
				requireOnly(t, vs, want)
			}
		})
	}
}

func TestColumnBackfillDefaultOverSmallThresholdCells(t *testing.T) {
	bigDefault := strings.Repeat("d", 600)
	s := newChunkScene(t, chunkBase(), catalog.StartBackfillColumn{Column: catalog.Column{
		Name: "big", Type: types.Of(types.String), Default: &catalog.Expression{SQL: "'" + bigDefault + "'"},
	}}, intRows(5, 6)...)

	var buf [binary.MaxVarintLen64]byte
	payload := []byte(bigDefault)
	mark := rowvalue.Mark{
		EncodedLength: uint64(len(payload)),
		MemorySize:    uint64(types.ValueSlotBytes + len(payload)),
		SHA256:        sha256.Sum256(payload),
		HasPrefix:     true,
	}
	copy(mark.StringPrefix[:], payload[:rowvalue.MarkStringPrefixBytes])

	buildRowAndCell := func(i int, v int64) (logentry.TablePut, logentry.TablePut) {
		n := binary.PutVarint(buf[:], v)
		var val []byte
		val = binary.AppendUvarint(val, 2)
		val = binary.AppendUvarint(val, uint64(n)+1)
		val = append(val, buf[:n]...)
		val = rowvalue.EncodeMarkField(val, 3, mark)
		ck, err := rowvalue.CellKey(s.rks[i], 3)
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: s.rks[i], Value: val}, logentry.TablePut{Key: ck, Value: payload}
	}

	row0, cell0 := buildRowAndCell(0, 5)
	row1, cell1 := buildRowAndCell(1, 6)
	checkAll := func(muts ...logentry.Mutation) (cellVs, jobVs []string) {
		ch, err := s.m.Decode(logentry.Entry{LSN: s.lsn + 1, CatalogVersion: 2, LeaderTime: ids.StampOf(chunkLeaderTime), Mutations: muts})
		if err != nil {
			t.Fatal(err)
		}
		CheckCells(s.m, ch, func(inv, format string, args ...any) {
			cellVs = append(cellVs, inv+": "+fmt.Sprintf(format, args...))
		})
		jc, ok := ClassifyJobCommit(s.m, opt.Some(shardmap.GlobalID), opt.Some(ids.StampOf(chunkLeaderTime)), ch)
		if !ok {
			t.Fatal("ClassifyJobCommit refused column backfill chunk with row_cell puts")
		}
		CheckJobCommit(s.m, opt.Some(shardmap.GlobalID), jc, ch, func(inv, format string, args ...any) {
			jobVs = append(jobVs, inv+": "+fmt.Sprintf(format, args...))
		})
		return cellVs, jobVs
	}

	cellVs, jobVs := checkAll(row0, cell0, row1, cell1, s.done(2))
	requireClean(t, cellVs)
	requireClean(t, jobVs)

	cellVs, jobVs = checkAll(row0, cell0, row1, s.done(2))
	if len(cellVs) != 1 || !strings.Contains(cellVs[0], "TX-2:") || !strings.Contains(cellVs[0], hex.EncodeToString(cell1.Key)) {
		t.Fatalf("missing cell put CheckCells violations = %v, want 1 TX-2 naming %x", cellVs, cell1.Key)
	}
	requireOnly(t, jobVs, "wrote undecodable row")
}
