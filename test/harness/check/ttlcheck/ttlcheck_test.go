package ttlcheck

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func mustCol(t *testing.T, tbl *catalog.Table, name string, typ types.Type) catalog.ColumnID {
	t.Helper()
	id, err := tbl.AddColumn(name, typ)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func mustNamePut(t *testing.T, ns ids.ObjectID, name string, kind catalog.ObjectKind, id ids.ObjectID) logentry.TablePut {
	t.Helper()
	val, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: kind, ID: id})
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TablePut{Key: catalog.NameKey(ns, name), Value: val}
}

func mustDescPut(t *testing.T, d catalog.Descriptor) logentry.TablePut {
	t.Helper()
	raw, err := catalog.EncodeDescriptor(d)
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TablePut{Key: catalog.DescriptorKey(d.Object().ID), Value: raw}
}

func encodeRowAndCells(t *testing.T, tbl *catalog.Table, tn tenant.Key, rowID ids.RowID, vals []types.Value) (rowKey, rowVal []byte, cellPuts []logentry.TablePut) {
	t.Helper()
	ct := codec.Table{TableRef: catalog.TableRef{Def: tbl}, Tenant: tn}
	var err error
	rowKey, rowVal, err = ct.EncodeRow(vals)
	if err != nil {
		t.Fatal(err)
	}
	// Move >512 B BYTES or STRING fields into external 0x2c row_cell puts.
	var rebuilt []byte
	rest := rowVal
	for len(rest) > 0 {
		cid, n := binary.Uvarint(rest)
		rest = rest[n:]
		tag, m := binary.Uvarint(rest)
		rest = rest[m:]
		if tag == 0 {
			rebuilt = binary.AppendUvarint(rebuilt, cid)
			rebuilt = binary.AppendUvarint(rebuilt, 0)
			continue
		}
		if tag >= rowvalue.MarkHeaderBase {
			mlen := int(tag - rowvalue.MarkHeaderBase)
			rebuilt = binary.AppendUvarint(rebuilt, cid)
			rebuilt = binary.AppendUvarint(rebuilt, tag)
			rebuilt = append(rebuilt, rest[:mlen]...)
			rest = rest[mlen:]
			continue
		}
		flen := int(tag - 1)
		payload := rest[:flen]
		rest = rest[flen:]
		pos, ok := tbl.ColumnIndex(catalog.ColumnID(cid))
		if ok && flen > 512 && (tbl.Columns[pos].Type.Kind() == types.Bytes || tbl.Columns[pos].Type.Kind() == types.String) {
			mk := rowvalue.Mark{
				EncodedLength: uint64(flen),
				MemorySize:    uint64(types.ValueSlotBytes + flen),
				SHA256:        sha256.Sum256(payload),
			}
			if tbl.Columns[pos].Type.Kind() == types.String {
				mk.HasPrefix = true
				copy(mk.StringPrefix[:], payload[:rowvalue.MarkStringPrefixBytes])
			}
			rebuilt = rowvalue.EncodeMarkField(rebuilt, uint32(cid), mk)
			ck, cerr := rowvalue.CellKey(rowKey, uint32(cid))
			if cerr != nil {
				t.Fatal(cerr)
			}
			cellPuts = append(cellPuts, logentry.TablePut{Key: ck, Value: bytes.Clone(payload)})
			continue
		}
		rebuilt = binary.AppendUvarint(rebuilt, cid)
		rebuilt = binary.AppendUvarint(rebuilt, tag)
		rebuilt = append(rebuilt, payload...)
	}
	if rowID != 0 {
		rebuilt = codec.PrependRowID(rebuilt, rowID)
	}
	return rowKey, rebuilt, cellPuts
}

func rowEntryMuts(t *testing.T, tbl *catalog.Table, tn tenant.Key, rowID ids.RowID, vals []types.Value) (rowKey, rowVal []byte, muts []logentry.Mutation, idxFwd, idxRev, uqKeys []byte, mapKey []byte) {
	t.Helper()
	var cells []logentry.TablePut
	rowKey, rowVal, cells = encodeRowAndCells(t, tbl, tn, rowID, vals)
	muts = append(muts, logentry.TablePut{Key: rowKey, Value: rowVal})
	for _, cp := range cells {
		muts = append(muts, cp)
	}
	ct := codec.Table{TableRef: catalog.TableRef{Def: tbl}, Tenant: tn}
	uks, err := ct.UniqueKeys(vals)
	if err != nil {
		t.Fatal(err)
	}
	for _, uk := range uks {
		uqKeys = uk
		muts = append(muts, logentry.TablePut{Key: uk, Value: nil})
	}
	_, kt, pk, err := tablekey.DecodeTableRowPrefix(rowKey, tbl.TenantTypeID())
	if err != nil {
		t.Fatal(err)
	}
	if catalog.HasRowIDs(tbl) && rowID != 0 {
		mk, merr := tablekey.RowIdMapKey(tbl.ID, kt, rowID)
		if merr != nil {
			t.Fatal(merr)
		}
		mapKey = mk
		muts = append(muts, logentry.TablePut{Key: mk, Value: pk})
	}
	if catalog.HasMaintenanceBitmapIndexes(tbl) && rowID != 0 {
		specs, serr := codec.MaintenanceBitmapIndexSpecs(tbl)
		if serr != nil {
			t.Fatal(serr)
		}
		chunkID := tablekey.BitmapChunkID(rowID)
		off := tablekey.BitmapChunkOffset(rowID)
		for _, spec := range specs {
			enc, eerr := spec.Encode(vals)
			if eerr != nil {
				t.Fatal(eerr)
			}
			rv, rerr := tablekey.BitmapReverseKey(tbl.ID, spec.ID, kt, rowID)
			if rerr != nil {
				t.Fatal(rerr)
			}
			idxRev = rv
			muts = append(muts, logentry.TablePut{Key: rv, Value: enc.RevVal})
			for _, fv := range enc.FwdVals {
				fk, ferr := tablekey.BitmapForwardKeyEncoded(tbl.ID, spec.ID, kt, fv, chunkID)
				if ferr != nil {
					t.Fatal(ferr)
				}
				idxFwd = fk
				chunk, cerr := bitmap.ApplyChunk(nil, []uint16{off}, nil)
				if cerr != nil {
					t.Fatal(cerr)
				}
				muts = append(muts, logentry.TablePut{Key: fk, Value: chunk})
			}
		}
	}
	return rowKey, rowVal, muts, idxFwd, idxRev, uqKeys, mapKey
}

func makeTS(t *testing.T, ts time.Time) types.Value {
	t.Helper()
	tv, err := timeval.ParseTimestamp(ts.UTC().Format(time.RFC3339Nano))
	if err != nil {
		t.Fatal(err)
	}
	return types.TimestampValue(tv)
}

func checkInv(f *checkcore.Findings, inv, substr string) bool {
	for _, v := range f.Violations() {
		if v.Invariant == inv && strings.Contains(v.Message, substr) {
			return true
		}
	}
	return false
}

func TestSceneNamesReturnsFreshSlice(t *testing.T) {
	a := SceneNames()
	if len(a) != 6 {
		t.Fatalf("SceneNames len = %d, want 6", len(a))
	}
	orig := a[0]
	a[0] = "mutated"
	if got := SceneNames()[0]; got != orig {
		t.Fatalf("SceneNames returned shared slice: got %q, want %q", got, orig)
	}
}

func TestTTLCheckRowDeleteHooksAndBigCell(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	past := base.Add(-time.Hour)
	future := base.Add(24 * time.Hour)

	hookStream := &catalog.Stream{
		ID:     20,
		OnFull: catalog.OnFullReject,
		Schema: catalog.EventSchema{
			ColumnSchema: catalog.ColumnSchema{
				Columns: []catalog.Column{
					catalog.NewColumn(1, mustColName(t, "type"), types.Of(types.String)),
					catalog.NewColumn(2, mustColName(t, "payload"), types.Of(types.Bytes)),
				},
				MaxColumnID: 2,
			},
		},
	}
	tbl := catalog.NewTable(10)
	idCol := mustCol(t, tbl, "id", types.Of(types.Int64))
	mustCol(t, tbl, "exp", types.Of(types.Timestamp))
	kindCol := mustCol(t, tbl, "kind", types.Of(types.String))
	bigCol := mustCol(t, tbl, "big", types.Of(types.Bytes))
	if err := tbl.SetPrimaryKey("pk", []catalog.ColumnID{idCol}); err != nil {
		t.Fatal(err)
	}
	tbl.RowTTL = opt.Some(catalog.TableTTLSpec{Expr: catalog.Expression{SQL: "exp"}})
	tbl.Indexes = []catalog.Index{{ID: 1, Column: kindCol, Stage: catalog.StagePublic, KeyVersion: catalog.NewEntryKeyVersion}}
	tbl.MaxIndexID = 1
	tbl.OnDeleteEmits = []catalog.OnDeleteEmit{
		{
			ID:              1,
			Name:            "h_pub",
			Stage:           catalog.StagePublic,
			Target:          catalog.StreamTarget{ID: hookStream.ID},
			TargetColumnIDs: []catalog.ColumnID{1, 2},
			Values:          []catalog.Expression{{SQL: "kind"}, {SQL: "big"}},
			Where:           opt.Some(catalog.Expression{SQL: "kind = 'emit'"}),
		},
		{
			ID:              2,
			Name:            "h_wo",
			Stage:           catalog.StageWriteOnly,
			Target:          catalog.StreamTarget{ID: hookStream.ID},
			TargetColumnIDs: []catalog.ColumnID{1, 2},
			Values:          []catalog.Expression{{SQL: "kind"}, {SQL: "big"}},
		},
	}
	woJobID, err := ids.ParseJobID("01960000-0000-7000-8000-000000000001")
	if err != nil {
		t.Fatal(err)
	}
	tbl.MaxDeleteHookID = 2
	tbl.PendingDDL = []catalog.PendingDDL{
		catalog.PendingAddOnDelete{
			Header: catalog.PendingDDLHeader{
				JobID: woJobID,
				Stage: catalog.StageWriteOnly,
			},
			HookID: 2,
		},
	}

	bigPayload := bytes.Repeat([]byte("z"), 700)
	encEv := func(kind string, payload []byte, idByte byte) []byte {
		t.Helper()
		b, err := codec.EncodeEventColumns(hookStream.Schema.Columns, []types.Value{types.StringValue(kind), types.BytesValue(string(payload))})
		if err != nil {
			t.Fatal(err)
		}
		ev := logentry.StreamEvent{
			EventID:   [16]byte{idByte},
			Seq:       1,
			EmittedAt: ids.EpochMicrosOf(base),
			VisibleAt: ids.EpochMicrosOf(base),
			Payload:   logentry.NewEventBytes(b),
		}
		raw, err := logentry.EncodeStreamEvent(ev)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}

	setup := func(t *testing.T, ts time.Time, kind string) (*Checker, []byte, []byte, []byte, []byte) {
		t.Helper()
		c := NewChecker(sqlmodel.DefaultTenantLayout(), true)
		if err := c.Observe(shardmap.MetaID, logentry.Entry{
			LSN: 1,
			Mutations: []logentry.Mutation{
				mustDescPut(t, hookStream),
				mustNamePut(t, catalog.PublicID, "ev_del", catalog.KindStream, hookStream.ID),
				mustDescPut(t, tbl),
				mustNamePut(t, catalog.PublicID, "t_row", catalog.KindTable, tbl.ID),
			},
		}, false); err != nil {
			t.Fatal(err)
		}
		rk, _, muts, idxFwd, idxRev, _, mapKey := rowEntryMuts(t, tbl, tenant.Key{}, 1, []types.Value{
			types.Int64Value(1), makeTS(t, ts), types.StringValue(kind), types.BytesValue(string(bigPayload)),
		})
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 1, Mutations: muts}, false); err != nil {
			t.Fatal(err)
		}
		return c, rk, idxFwd, idxRev, mapKey
	}

	t.Run("valid expired delete with hook and big cell", func(t *testing.T) {
		c, rk, idxFwd, idxRev, mapKey := setup(t, past, "emit")
		ck, err := rowvalue.CellKey(rk, uint32(bigCol))
		if err != nil {
			t.Fatal(err)
		}
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{
			LeaderTime: base,
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TableDelete{Key: rk},
				logentry.TableDelete{Key: ck},
				logentry.TableDelete{Key: mapKey},
				logentry.TableDelete{Key: idxRev},
				logentry.TableDelete{Key: idxFwd},
				logentry.StreamAppend{Stream: logentry.StreamID(hookStream.ID), Position: 1, Events: [][]byte{encEv("emit", bigPayload, 1)}},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) != 0 {
			t.Fatalf("unexpected violations: %+v", f.Violations())
		}
		for _, sc := range []string{SceneTTLRowDeleted, SceneTTLRowDeleteHookEmitted, SceneTTLIndexDeltaChecked, SceneTTLBigCellChecked} {
			if f.Scenes()[sc] == 0 {
				t.Errorf("scene %q = 0, want > 0", sc)
			}
		}
	})

	t.Run("premature delete before deadline rejected", func(t *testing.T) {
		c, rk, idxFwd, idxRev, mapKey := setup(t, future, "emit")
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{
			LeaderTime: base,
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TableDelete{Key: rk},
				logentry.TableDelete{Key: mapKey},
				logentry.TableDelete{Key: idxRev},
				logentry.TableDelete{Key: idxFwd},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "TTLNoChange") {
			t.Fatalf("violations = %+v, want JB-5 TTLNoChange", f.Violations())
		}
	})

	t.Run("missing ON DELETE hook emit rejected", func(t *testing.T) {
		c, rk, idxFwd, idxRev, mapKey := setup(t, past, "emit")
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{
			LeaderTime: base,
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TableDelete{Key: rk},
				logentry.TableDelete{Key: mapKey},
				logentry.TableDelete{Key: idxRev},
				logentry.TableDelete{Key: idxFwd},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "missing 1 ON DELETE StreamAppend") {
			t.Fatalf("violations = %+v, want JB-5 missing hook emit", f.Violations())
		}
	})

	t.Run("WHERE false emits zero events", func(t *testing.T) {
		c, rk, idxFwd, idxRev, mapKey := setup(t, past, "skip")
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{
			LeaderTime: base,
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TableDelete{Key: rk},
				logentry.TableDelete{Key: mapKey},
				logentry.TableDelete{Key: idxRev},
				logentry.TableDelete{Key: idxFwd},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) != 0 {
			t.Fatalf("unexpected violations: %+v", f.Violations())
		}
	})

	t.Run("extra StreamAppend rejected", func(t *testing.T) {
		c, rk, idxFwd, idxRev, mapKey := setup(t, past, "skip")
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{
			LeaderTime: base,
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TableDelete{Key: rk},
				logentry.TableDelete{Key: mapKey},
				logentry.TableDelete{Key: idxRev},
				logentry.TableDelete{Key: idxFwd},
				logentry.StreamAppend{Stream: logentry.StreamID(hookStream.ID), Position: 1, Events: [][]byte{encEv("skip", bigPayload, 2)}},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "unexpected StreamAppend") {
			t.Fatalf("violations = %+v, want JB-5 unexpected StreamAppend", f.Violations())
		}
	})

	t.Run("missing index delete rejected", func(t *testing.T) {
		c, rk, _, idxRev, mapKey := setup(t, past, "skip")
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{
			LeaderTime: base,
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TableDelete{Key: rk},
				logentry.TableDelete{Key: mapKey},
				logentry.TableDelete{Key: idxRev},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "missing entry delete") {
			t.Fatalf("violations = %+v, want JB-5 missing entry delete", f.Violations())
		}
	})
}

func TestTTLCheckColumnUpdateGeneratedNoOpAndExternalCellPreservation(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	past := base.Add(-time.Hour)
	future := base.Add(24 * time.Hour)

	tbl := catalog.NewTable(30)
	idCol := mustCol(t, tbl, "id", types.Of(types.Int64))
	nullableTS, err := types.NullableOf(types.Of(types.Timestamp))
	if err != nil {
		t.Fatal(err)
	}
	mustCol(t, tbl, "row_exp", nullableTS)
	mustCol(t, tbl, "col_exp", types.Of(types.Timestamp))
	tagCol := mustCol(t, tbl, "tag", types.Of(types.String))
	genCol := mustCol(t, tbl, "gen", types.Of(types.String))
	keepCol := mustCol(t, tbl, "keep", types.Of(types.String))
	if err := tbl.SetPrimaryKey("pk", []catalog.ColumnID{idCol}); err != nil {
		t.Fatal(err)
	}
	tbl.RowTTL = opt.Some(catalog.TableTTLSpec{Expr: catalog.Expression{SQL: "row_exp"}})
	posTag, _ := tbl.ColumnIndex(tagCol)
	tbl.Columns[posTag].TTL = opt.Some(catalog.ColumnTTLSpec{
		Expr:    catalog.Expression{SQL: "col_exp"},
		SetExpr: catalog.Expression{SQL: "'expired'"},
	})
	posGen, _ := tbl.ColumnIndex(genCol)
	tbl.Columns[posGen].Generated = &catalog.Expression{SQL: "tag || '_g'"}
	tbl.Indexes = []catalog.Index{{ID: 1, Column: tagCol, Stage: catalog.StagePublic, KeyVersion: catalog.NewEntryKeyVersion}}
	tbl.MaxIndexID = 1

	keepBig := strings.Repeat("k", 700)
	keepBigCorrupt := strings.Repeat("X", 700)

	setup := func(t *testing.T, rowTS types.Value, colTS time.Time, tag, gen, keep string) (*Checker, []byte, []byte, []byte) {
		t.Helper()
		c := NewChecker(sqlmodel.DefaultTenantLayout(), true)
		if err := c.Observe(shardmap.MetaID, logentry.Entry{
			LSN: 1,
			Mutations: []logentry.Mutation{
				mustDescPut(t, tbl),
				mustNamePut(t, catalog.PublicID, "t_col", catalog.KindTable, tbl.ID),
			},
		}, false); err != nil {
			t.Fatal(err)
		}
		rk, _, muts, idxFwd, idxRev, _, _ := rowEntryMuts(t, tbl, tenant.Key{}, 1, []types.Value{
			types.Int64Value(1), rowTS, makeTS(t, colTS), types.StringValue(tag), types.StringValue(gen), types.StringValue(keep),
		})
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 1, Mutations: muts}, false); err != nil {
			t.Fatal(err)
		}
		return c, rk, idxFwd, idxRev
	}

	buildUpd := func(t *testing.T, tag, gen, keep string, oldFwd, oldRev []byte) []logentry.Mutation {
		t.Helper()
		rk, rv, muts, newFwd, newRev, _, _ := rowEntryMuts(t, tbl, tenant.Key{}, 1, []types.Value{
			types.Int64Value(1), types.Null(), makeTS(t, past), types.StringValue(tag), types.StringValue(gen), types.StringValue(keep),
		})
		ck, err := rowvalue.CellKey(rk, uint32(keepCol))
		if err != nil {
			t.Fatal(err)
		}
		out := []logentry.Mutation{logentry.TablePut{Key: rk, Value: rv}}
		for _, m := range muts {
			if p, ok := m.(logentry.TablePut); ok {
				if bytes.Equal(p.Key, ck) && keep == keepBig {
					continue
				}
				if bytes.Equal(p.Key, newFwd) || bytes.Equal(p.Key, newRev) {
					out = append(out, p)
				}
			}
		}
		if !bytes.Equal(oldFwd, newFwd) {
			out = append(out, logentry.TableDelete{Key: oldFwd})
		}
		if !bytes.Equal(oldRev, newRev) {
			out = append(out, logentry.TableDelete{Key: oldRev})
		}
		return out
	}

	t.Run("valid column update with generated column and untouched big cell", func(t *testing.T) {
		c, _, oldFwd, oldRev := setup(t, types.Null(), past, "active", "active_g", keepBig)
		muts := buildUpd(t, "expired", "expired_g", keepBig, oldFwd, oldRev)
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{LeaderTime: base, TTLOrigin: true, Mutations: muts}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) != 0 {
			t.Fatalf("unexpected violations: %+v", f.Violations())
		}
		for _, sc := range []string{SceneTTLColumnUpdated, SceneTTLGeneratedRecomputed, SceneTTLIndexDeltaChecked, SceneTTLBigCellChecked} {
			if f.Scenes()[sc] == 0 {
				t.Errorf("scene %q = 0, want > 0", sc)
			}
		}
	})

	t.Run("row TTL takes precedence over column TTL", func(t *testing.T) {
		c, _, oldFwd, oldRev := setup(t, makeTS(t, past), past, "active", "active_g", keepBig)
		muts := buildUpd(t, "expired", "expired_g", keepBig, oldFwd, oldRev)
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{LeaderTime: base, TTLOrigin: true, Mutations: muts}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "TTLDelete") {
			t.Fatalf("violations = %+v, want JB-5 TTLDelete", f.Violations())
		}
	})

	t.Run("no-op rewrite rejected", func(t *testing.T) {
		c, _, oldFwd, oldRev := setup(t, types.Null(), past, "expired", "expired_g", keepBig)
		muts := buildUpd(t, "expired", "expired_g", keepBig, oldFwd, oldRev)
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{LeaderTime: base, TTLOrigin: true, Mutations: muts}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "TTLNoChange") {
			t.Fatalf("violations = %+v, want JB-5 TTLNoChange", f.Violations())
		}
	})

	t.Run("corrupted untouched external cell detected", func(t *testing.T) {
		c, rk, oldFwd, oldRev := setup(t, types.Null(), past, "active", "active_g", keepBig)
		muts := buildUpd(t, "expired", "expired_g", keepBigCorrupt, oldFwd, oldRev)
		ck, err := rowvalue.CellKey(rk, uint32(keepCol))
		if err != nil {
			t.Fatal(err)
		}
		muts = append(muts, logentry.TablePut{Key: ck, Value: []byte(keepBigCorrupt)})
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{LeaderTime: base, TTLOrigin: true, Mutations: muts}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "updated non-expired column \"keep\"") {
			t.Fatalf("violations = %+v, want JB-5 untouched column keep", f.Violations())
		}
	})

	t.Run("wrong generated column rejected", func(t *testing.T) {
		c, _, oldFwd, oldRev := setup(t, types.Null(), past, "active", "active_g", keepBig)
		muts := buildUpd(t, "expired", "wrong_g", keepBig, oldFwd, oldRev)
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{LeaderTime: base, TTLOrigin: true, Mutations: muts}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "column \"gen\"") {
			t.Fatalf("violations = %+v, want JB-5 column gen mismatch", f.Violations())
		}
	})

	t.Run("future column deadline rejected", func(t *testing.T) {
		c, _, oldFwd, oldRev := setup(t, types.Null(), future, "active", "active_g", keepBig)
		muts := buildUpd(t, "expired", "expired_g", keepBig, oldFwd, oldRev)
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{LeaderTime: base, TTLOrigin: true, Mutations: muts}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "TTLNoChange") {
			t.Fatalf("violations = %+v, want JB-5 TTLNoChange", f.Violations())
		}
	})
}

func TestTTLCheckFencedTenantMultiTenantAndDisallowedMutations(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	past := base.Add(-time.Hour)
	layout := sqlmodel.DefaultTenantLayout()
	nt := &catalog.NominalType{ID: ids.ObjectID(layout.Base()), Base: types.Of(types.String), IsTenant: true}
	tbl := catalog.NewTable(40)
	gCol := mustCol(t, tbl, "g", types.NominalOf(types.NominalTarget{ID: nt.ID, Schema: "public", Name: sqlmodel.TenantTypeName, IsTenant: true}, types.Of(types.String)))
	idCol := mustCol(t, tbl, "id", types.Of(types.Int64))
	mustCol(t, tbl, "exp", types.Of(types.Timestamp))
	tbl.TenantColumn = gCol
	tbl.TenantType = ids.TenantTypeID(nt.ID)
	if err := tbl.SetPrimaryKey("pk", []catalog.ColumnID{idCol}); err != nil {
		t.Fatal(err)
	}
	tbl.RowTTL = opt.Some(catalog.TableTTLSpec{Expr: catalog.Expression{SQL: "exp"}})

	ttID := ids.TenantTypeID(nt.ID)
	tn1, err := tenant.Parse(ttID, "t1", "test")
	if err != nil {
		t.Fatal(err)
	}
	tn2, err := tenant.Parse(ttID, "t2", "test")
	if err != nil {
		t.Fatal(err)
	}
	kt1 := keyspace.ForTenant(ttID, "t1")
	fk1, err := keyspace.TenantFenceKey(kt1)
	if err != nil {
		t.Fatal(err)
	}

	c := NewChecker(layout, true)
	if err := c.Observe(shardmap.MetaID, logentry.Entry{
		LSN: 100, // Meta LSN deliberately far ahead of Data Shard LSN.
		Mutations: []logentry.Mutation{
			mustDescPut(t, nt),
			mustNamePut(t, catalog.PublicID, sqlmodel.TenantTypeName, catalog.KindType, nt.ID),
			mustDescPut(t, tbl),
			mustNamePut(t, catalog.PublicID, "tn_ttl", catalog.KindTable, tbl.ID),
		},
	}, false); err != nil {
		t.Fatal(err)
	}
	rk1, _, m1, _, _, _, _ := rowEntryMuts(t, tbl, tn1, 0, []types.Value{types.StringValue("t1"), types.Int64Value(1), makeTS(t, past)})
	rk2, _, m2, _, _, _, _ := rowEntryMuts(t, tbl, tn2, 0, []types.Value{types.StringValue("t2"), types.Int64Value(2), makeTS(t, past)})
	fenceVal := keyspace.EncodeTenantFence(keyspace.TenantFence{FenceID: [16]byte{1}, TokenDigest: [32]byte{2}})
	shard1 := ids.ShardID("shard_1")
	shard2 := ids.ShardID("shard_2")
	if err := c.Observe(shard1, logentry.Entry{LSN: 1, Mutations: slices.Concat(m1, []logentry.Mutation{logentry.TablePut{Key: fk1, Value: fenceVal}})}, false); err != nil {
		t.Fatal(err)
	}
	if err := c.Observe(shard2, logentry.Entry{LSN: 1, Mutations: m2}, false); err != nil {
		t.Fatal(err)
	}

	// Fenced tenant on shard1 -> TN-4.
	var f1 checkcore.Findings
	if err := c.CheckAndApply(&f1, shard1, 2, logentry.Entry{LeaderTime: base, TTLOrigin: true, Mutations: []logentry.Mutation{logentry.TableDelete{Key: rk1}}}); err != nil {
		t.Fatal(err)
	}
	if !checkInv(&f1, "TN-4", "fenced tenant") {
		t.Fatalf("shard1 violations = %+v, want TN-4 fenced tenant", f1.Violations())
	}

	// Unfenced tenant on shard2 (independent of shard1 fence and Meta LSN 100) -> clean.
	var f2 checkcore.Findings
	if err := c.CheckAndApply(&f2, shard2, 2, logentry.Entry{LeaderTime: base, TTLOrigin: true, Mutations: []logentry.Mutation{logentry.TableDelete{Key: rk2}}}); err != nil {
		t.Fatal(err)
	}
	if len(f2.Violations()) != 0 {
		t.Fatalf("shard2 violations = %+v, want none", f2.Violations())
	}

	// Multi-tenant chunk -> TN-1.
	if err := c.Observe(shard2, logentry.Entry{LSN: 3, Mutations: slices.Concat(m1, m2)}, false); err != nil {
		t.Fatal(err)
	}
	var fMulti checkcore.Findings
	if err := c.CheckAndApply(&fMulti, shard2, 4, logentry.Entry{LeaderTime: base, TTLOrigin: true, Mutations: []logentry.Mutation{logentry.TableDelete{Key: rk1}, logentry.TableDelete{Key: rk2}}}); err != nil {
		t.Fatal(err)
	}
	if !checkInv(&fMulti, "TN-1", "multiple tenants") {
		t.Fatalf("multi-tenant violations = %+v, want TN-1", fMulti.Violations())
	}

	// Disallowed fence mutation and range delete -> TN-4 and TX-2.
	var fBad checkcore.Findings
	if err := c.CheckAndApply(&fBad, shard2, 5, logentry.Entry{
		LeaderTime: base,
		TTLOrigin:  true,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: fk1, Value: fenceVal},
			logentry.TableDeleteRange{Lower: []byte{0x02}, Upper: []byte{0x03}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if !checkInv(&fBad, "TN-4", "tenant_fence") || !checkInv(&fBad, "TX-2", "delete range") {
		t.Fatalf("disallowed violations = %+v, want TN-4 and TX-2", fBad.Violations())
	}
}

func TestTTLCheckUniqueConstraintWithPrimaryAndTenantKey(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	past := base.Add(-time.Hour)
	nullableStr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}

	t.Run("global table with unique column TTL", func(t *testing.T) {
		tbl := catalog.NewTable(40)
		idCol := mustCol(t, tbl, "id", types.Of(types.Int64))
		mustCol(t, tbl, "exp", types.Of(types.Timestamp))
		uqCol := mustCol(t, tbl, "uq", nullableStr)
		if err := tbl.SetPrimaryKey("pk", []catalog.ColumnID{idCol}); err != nil {
			t.Fatal(err)
		}
		if _, err := tbl.AddUnique("u_uq", []catalog.ColumnID{uqCol}); err != nil {
			t.Fatal(err)
		}
		posUQ, _ := tbl.ColumnIndex(uqCol)
		tbl.Columns[posUQ].TTL = opt.Some(catalog.ColumnTTLSpec{
			Expr:    catalog.Expression{SQL: "exp"},
			SetExpr: catalog.Expression{SQL: "NULL"},
		})

		c := NewChecker(sqlmodel.DefaultTenantLayout(), false)
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{
			LSN: 1,
			Mutations: []logentry.Mutation{
				mustDescPut(t, tbl),
				mustNamePut(t, catalog.PublicID, "ttl_uq", catalog.KindTable, tbl.ID),
			},
		}, false); err != nil {
			t.Fatal(err)
		}
		oldRK, _, oldMuts, _, _, oldUQ, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(1), makeTS(t, past), types.StringValue("u1")})
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 2, Mutations: oldMuts}, false); err != nil {
			t.Fatal(err)
		}
		_, newRV, _, _, _, newUQ, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(1), makeTS(t, past), types.Null()})

		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: base,
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: oldRK, Value: newRV},
				logentry.TableDelete{Key: oldUQ},
				logentry.TablePut{Key: newUQ, Value: nil},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) != 0 {
			t.Fatalf("unexpected violations: %+v", f.Violations())
		}
	})

	t.Run("tenanted table with unique column TTL", func(t *testing.T) {
		layout := sqlmodel.DefaultTenantLayout()
		nt := &catalog.NominalType{ID: ids.ObjectID(layout.Base()), Base: types.Of(types.String), IsTenant: true}
		gType := types.NominalOf(types.NominalTarget{ID: nt.ID, Schema: catalog.PublicName, Name: sqlmodel.TenantTypeName, IsTenant: true}, types.Of(types.String))
		tbl := catalog.NewTable(41)
		gCol := mustCol(t, tbl, "g", gType)
		idCol := mustCol(t, tbl, "id", types.Of(types.Int64))
		mustCol(t, tbl, "exp", types.Of(types.Timestamp))
		uqCol := mustCol(t, tbl, "uq", nullableStr)
		tbl.TenantColumn = gCol
		tbl.TenantType = ids.TenantTypeID(nt.ID)
		if err := tbl.SetPrimaryKey("pk", []catalog.ColumnID{idCol}); err != nil {
			t.Fatal(err)
		}
		if _, err := tbl.AddUnique("u_uq", []catalog.ColumnID{uqCol}); err != nil {
			t.Fatal(err)
		}
		posUQ, _ := tbl.ColumnIndex(uqCol)
		tbl.Columns[posUQ].TTL = opt.Some(catalog.ColumnTTLSpec{
			Expr:    catalog.Expression{SQL: "exp"},
			SetExpr: catalog.Expression{SQL: "NULL"},
		})
		tn, err := tenant.Parse(ids.TenantTypeID(nt.ID), "t1", "test")
		if err != nil {
			t.Fatal(err)
		}

		c := NewChecker(layout, false)
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{
			LSN: 1,
			Mutations: []logentry.Mutation{
				mustDescPut(t, nt),
				mustNamePut(t, catalog.PublicID, sqlmodel.TenantTypeName, catalog.KindType, nt.ID),
				mustDescPut(t, tbl),
				mustNamePut(t, catalog.PublicID, "ttl_tn_uq", catalog.KindTable, tbl.ID),
			},
		}, false); err != nil {
			t.Fatal(err)
		}
		oldRK, _, oldMuts, _, _, oldUQ, _ := rowEntryMuts(t, tbl, tn, 0, []types.Value{types.StringValue("t1"), types.Int64Value(1), makeTS(t, past), types.StringValue("u1")})
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 2, Mutations: oldMuts}, false); err != nil {
			t.Fatal(err)
		}
		_, newRV, _, _, _, newUQ, _ := rowEntryMuts(t, tbl, tn, 0, []types.Value{types.StringValue("t1"), types.Int64Value(1), makeTS(t, past), types.Null()})

		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: base,
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: oldRK, Value: newRV},
				logentry.TableDelete{Key: oldUQ},
				logentry.TablePut{Key: newUQ, Value: nil},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) != 0 {
			t.Fatalf("unexpected violations: %+v", f.Violations())
		}
	})
}

func mustColName(t *testing.T, s string) types.ValidName {
	t.Helper()
	n, err := types.ParseName("column", s)
	if err != nil {
		t.Fatal(err)
	}
	return n
}
