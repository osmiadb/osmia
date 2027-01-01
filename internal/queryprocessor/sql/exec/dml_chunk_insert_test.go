package exec

import (
	"bytes"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type requireRecordingTxn struct {
	*pageTestTxn
	reqs   []txn.Precondition
	raises []uint64
}

func (r *requireRecordingTxn) Require(p txn.Precondition) {
	r.reqs = append(r.reqs, p)
}

func (r *requireRecordingTxn) RaiseOnCommit(_ commitrequest.Mark, _ uint64, floor uint64) error {
	r.raises = append(r.raises, floor)
	return nil
}

func TestInsertSelectChunkUnnestWhereEstimateWroteAndPending(t *testing.T) {
	arrStr, err := types.ArrayOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	src := catalog.NewTable(41)
	sID, _ := src.AddColumn("id", types.Of(types.Int64))
	_, _ = src.AddColumn("tags", arrStr)
	_ = src.SetPrimaryKey("_pkey", []catalog.ColumnID{sID})

	dst := catalog.NewTable(42)
	dID, _ := dst.AddColumn("id", types.Of(types.Int64))
	dTag, _ := dst.AddColumn("tag", types.Of(types.String))
	_ = dst.SetPrimaryKey("_pkey", []catalog.ColumnID{dID, dTag})

	cat := newMultiCatalog(
		namedTable{name: "src", tbl: src},
		namedTable{name: "dst", tbl: dst},
	)
	frozen := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)

	t.Run("unnest_where_filters_tags_and_plain_insert_records_wrote", func(t *testing.T) {
		base := newPageTestTxn(cat)
		srcAt := codec.Prepare(catalog.TableRef{Def: src, Name: "public.src"})
		acct := newMemAcct(t, nil)
		for id := int64(1); id <= 6; id++ {
			row, e := codec.Encode(srcAt, []types.Value{
				types.Int64Value(id),
				types.ArrayValue([]types.Value{types.StringValue("keep1"), types.StringValue("skip"), types.StringValue("keep2")}),
			})
			if e != nil {
				t.Fatal(e)
			}
			if e := rowwrite.Apply(base, acct, &srcAt, "VALUES", rowwrite.Change{New: checkedRow(t, srcAt, row.Values)}); e != nil {
				t.Fatal(e)
			}
		}
		tx := &requireRecordingTxn{pageTestTxn: base}
		pl := planSQL(t, base, "INSERT INTO dst (id, tag) SELECT s.id, tag FROM src AS s, unnest(s.tags) AS tag WHERE tag <> 'skip'", nil, false)
		res, e := ExecuteDMLChunk(tx, newMemAcct(t, nil), pl, bind.Values(), &pageTestLeader{}, DMLChunkOptions{
			AfterPK:       opt.None[[]byte](),
			MaxRows:       100,
			MaxReadBytes:  64 << 20,
			MaxWriteBytes: 64 << 20,
			FrozenNow:     frozen,
		})
		if e != nil {
			t.Fatalf("ExecuteDMLChunk: %v", e)
		}
		if !res.ReachedEnd || res.ProcessedRows != 12 {
			t.Fatalf("unnest WHERE chunk = %+v, want ProcessedRows=12 ReachedEnd=true", res)
		}
		if len(tx.reqs) != 1 {
			t.Fatalf("rowwrite.Wrote preconditions = %d, want 1", len(tx.reqs))
		}
	})

	t.Run("unnest_write_size_estimate_splits_chunk", func(t *testing.T) {
		base := newPageTestTxn(cat)
		srcAt := codec.Prepare(catalog.TableRef{Def: src, Name: "public.src"})
		acct := newMemAcct(t, nil)
		wide := strings.Repeat("x", 1024)
		for id := int64(1); id <= 4; id++ {
			row, e := codec.Encode(srcAt, []types.Value{
				types.Int64Value(id),
				types.ArrayValue([]types.Value{types.StringValue(wide + "a"), types.StringValue(wide + "b")}),
			})
			if e != nil {
				t.Fatal(e)
			}
			if e := rowwrite.Apply(base, acct, &srcAt, "VALUES", rowwrite.Change{New: checkedRow(t, srcAt, row.Values)}); e != nil {
				t.Fatal(e)
			}
		}
		pl := planSQL(t, base, "INSERT INTO dst (id, tag) SELECT s.id, tag FROM src AS s, unnest(s.tags) AS tag", nil, false)
		res, e := ExecuteDMLChunk(base, newMemAcct(t, nil), pl, bind.Values(), &pageTestLeader{}, DMLChunkOptions{
			AfterPK:       opt.None[[]byte](),
			MaxRows:       100,
			MaxReadBytes:  64 << 20,
			MaxWriteBytes: 1500,
			FrozenNow:     frozen,
		})
		if e != nil {
			t.Fatalf("ExecuteDMLChunk(MaxWriteBytes): %v", e)
		}
		if res.ReachedEnd || res.ProcessedRows != 2 || !res.LastPK.IsSome() {
			t.Fatalf("unnest MaxWriteBytes chunk = %+v, want 1 source row (2 output rows) with ReachedEnd=false", res)
		}
	})

	t.Run("on_conflict_do_nothing_with_conflicting_row", func(t *testing.T) {
		base := newPageTestTxn(cat)
		srcAt := codec.Prepare(catalog.TableRef{Def: src, Name: "public.src"})
		dstAt := codec.Prepare(catalog.TableRef{Def: dst, Name: "public.dst"})
		acct := newMemAcct(t, nil)
		for id := int64(1); id <= 3; id++ {
			row, e := codec.Encode(srcAt, []types.Value{
				types.Int64Value(id),
				types.ArrayValue([]types.Value{types.StringValue("t")}),
			})
			if e != nil {
				t.Fatal(e)
			}
			if e := rowwrite.Apply(base, acct, &srcAt, "VALUES", rowwrite.Change{New: checkedRow(t, srcAt, row.Values)}); e != nil {
				t.Fatal(e)
			}
		}
		existing, e := codec.Encode(dstAt, []types.Value{types.Int64Value(2), types.StringValue("t")})
		if e != nil {
			t.Fatal(e)
		}
		if e := rowwrite.Apply(base, acct, &dstAt, "VALUES", rowwrite.Change{New: checkedRow(t, dstAt, existing.Values)}); e != nil {
			t.Fatal(e)
		}
		pl := planSQL(t, base, "INSERT INTO dst (id, tag) SELECT s.id, tag FROM src AS s, unnest(s.tags) AS tag ON CONFLICT (id, tag) DO NOTHING", nil, false)
		res, e := ExecuteDMLChunk(base, newMemAcct(t, nil), pl, bind.Values(), &pageTestLeader{}, DMLChunkOptions{
			AfterPK:       opt.None[[]byte](),
			MaxRows:       100,
			MaxReadBytes:  64 << 20,
			MaxWriteBytes: 64 << 20,
			FrozenNow:     frozen,
		})
		if e != nil {
			t.Fatalf("ExecuteDMLChunk(DO NOTHING): %v", e)
		}
		if !res.ReachedEnd || res.ProcessedRows != 2 {
			t.Fatalf("DO NOTHING chunk = %+v, want ProcessedRows=2 ReachedEnd=true", res)
		}
	})
}

func TestInsertSelectChunkPendingApplyRaisesAutoIncrement(t *testing.T) {
	src := catalog.NewTable(51)
	sID, _ := src.AddColumn("id", types.Of(types.Int64))
	_ = src.SetPrimaryKey("_pkey", []catalog.ColumnID{sID})

	dst := catalog.NewTable(52)
	dID, _ := dst.AddColumn("id", types.Of(types.Int64))
	_, _ = dst.AddColumn("note", types.Of(types.String))
	dst.Columns[0].AutoIncrement = true
	_ = dst.SetPrimaryKey("_pkey", []catalog.ColumnID{dID})

	cat := newMultiCatalog(
		namedTable{name: "src", tbl: src},
		namedTable{name: "dst", tbl: dst},
	)
	base := newPageTestTxn(cat)
	tx := &requireRecordingTxn{pageTestTxn: base}
	srcAt := codec.Prepare(catalog.TableRef{Def: src, Name: "public.src"})
	acct := newMemAcct(t, nil)
	for _, id := range []int64{10, 50} {
		row, e := codec.Encode(srcAt, []types.Value{types.Int64Value(id)})
		if e != nil {
			t.Fatal(e)
		}
		if e := rowwrite.Apply(base, acct, &srcAt, "VALUES", rowwrite.Change{New: checkedRow(t, srcAt, row.Values)}); e != nil {
			t.Fatal(e)
		}
	}
	pl := planSQL(t, base, "INSERT INTO dst (id, note) SELECT id, 'x' FROM src", nil, false)
	res, e := ExecuteDMLChunk(tx, newMemAcct(t, nil), pl, bind.Values(), &pageTestLeader{}, DMLChunkOptions{
		AfterPK:       opt.None[[]byte](),
		MaxRows:       100,
		MaxReadBytes:  64 << 20,
		MaxWriteBytes: 64 << 20,
		FrozenNow:     time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC),
	})
	if e != nil {
		t.Fatalf("ExecuteDMLChunk: %v", e)
	}
	if !res.ReachedEnd || res.ProcessedRows != 2 {
		t.Fatalf("plain insert chunk = %+v, want ProcessedRows=2 ReachedEnd=true", res)
	}
	if len(tx.raises) == 0 || tx.raises[len(tx.raises)-1] < 50 {
		t.Fatalf("pending.apply RaiseOnCommit floors = %v, want floor >= 50", tx.raises)
	}
}

func TestInsertSelectChunkDoUpdateReadsOldRowRaisesAndRecordsWrite(t *testing.T) {
	src := catalog.NewTable(61)
	sID, _ := src.AddColumn("id", types.Of(types.Int64))
	_, _ = src.AddColumn("n", types.Of(types.Int64))
	_ = src.SetPrimaryKey("_pkey", []catalog.ColumnID{sID})

	dst := catalog.NewTable(62)
	dID, _ := dst.AddColumn("id", types.Of(types.Int64))
	_, _ = dst.AddColumn("n", types.Of(types.Int64))
	_, _ = dst.AddColumn("keep", typestest.Nullable(types.Of(types.String)))
	dst.Columns[0].AutoIncrement = true
	_ = dst.SetPrimaryKey("_pkey", []catalog.ColumnID{dID})

	cat := newMultiCatalog(namedTable{name: "src", tbl: src}, namedTable{name: "dst", tbl: dst})
	base := newPageTestTxn(cat)
	put := func(def *catalog.Table, name string, vals ...types.Value) {
		t.Helper()
		at := codec.Prepare(catalog.TableRef{Def: def, Name: name})
		row, err := codec.Encode(at, vals)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(base, newMemAcct(t, nil), &at, "VALUES", rowwrite.Change{New: checkedRow(t, at, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []int64{1, 2, 77} {
		put(src, "public.src", types.Int64Value(id), types.Int64Value(id*10))
	}
	put(dst, "public.dst", types.Int64Value(2), types.Int64Value(1000), types.StringValue("kept"))

	tx := &requireRecordingTxn{pageTestTxn: base}
	pl := planSQL(t, base, "INSERT INTO dst (id, n) SELECT id, n FROM src ON CONFLICT (id) DO UPDATE SET n = dst.n + excluded.n", nil, false)
	res, err := ExecuteDMLChunk(tx, newMemAcct(t, nil), pl, bind.Values(), &pageTestLeader{}, DMLChunkOptions{
		AfterPK:       opt.None[[]byte](),
		MaxRows:       100,
		MaxReadBytes:  64 << 20,
		MaxWriteBytes: 64 << 20,
		FrozenNow:     time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("ExecuteDMLChunk: %v", err)
	}
	if !res.ReachedEnd || res.ProcessedRows != 3 {
		t.Fatalf("DO UPDATE chunk = %+v, want ProcessedRows=3 ReachedEnd=true", res)
	}

	dstAt := codec.Prepare(catalog.TableRef{Def: dst, Name: "public.dst"})
	want, err := codec.Encode(dstAt, []types.Value{types.Int64Value(2), types.Int64Value(1020), types.StringValue("kept")})
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := base.Get(nil, want.Key())
	if err != nil || !ok {
		t.Fatalf("updated row: found %v, err %v", ok, err)
	}
	_, columns, err := codec.DecodeRowIDPrefix(dst.ID, got)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(columns, want.Value()) {
		t.Fatalf("updated row columns = %x, want %x", columns, want.Value())
	}
	if !slices.Equal(tx.raises, []uint64{77}) {
		t.Fatalf("AUTO_INCREMENT raises = %v, want [77]", tx.raises)
	}
	if len(tx.reqs) != 1 {
		t.Fatalf("rowwrite.Wrote preconditions = %d, want 1", len(tx.reqs))
	}
}
