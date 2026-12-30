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
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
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
			LeaderTime: ids.StampOf(base),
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
			LeaderTime: ids.StampOf(base),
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
			LeaderTime: ids.StampOf(base),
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
			LeaderTime: ids.StampOf(base),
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
			LeaderTime: ids.StampOf(base),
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
			LeaderTime: ids.StampOf(base),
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
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{LeaderTime: ids.StampOf(base), TTLOrigin: true, Mutations: muts}); err != nil {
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
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{LeaderTime: ids.StampOf(base), TTLOrigin: true, Mutations: muts}); err != nil {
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
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{LeaderTime: ids.StampOf(base), TTLOrigin: true, Mutations: muts}); err != nil {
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
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{LeaderTime: ids.StampOf(base), TTLOrigin: true, Mutations: muts}); err != nil {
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
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{LeaderTime: ids.StampOf(base), TTLOrigin: true, Mutations: muts}); err != nil {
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
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{LeaderTime: ids.StampOf(base), TTLOrigin: true, Mutations: muts}); err != nil {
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
	if err := c.CheckAndApply(&f1, shard1, 2, logentry.Entry{LeaderTime: ids.StampOf(base), TTLOrigin: true, Mutations: []logentry.Mutation{logentry.TableDelete{Key: rk1}}}); err != nil {
		t.Fatal(err)
	}
	if !checkInv(&f1, "TN-4", "fenced tenant") {
		t.Fatalf("shard1 violations = %+v, want TN-4 fenced tenant", f1.Violations())
	}

	// Unfenced tenant on shard2 (independent of shard1 fence and Meta LSN 100) -> clean.
	var f2 checkcore.Findings
	if err := c.CheckAndApply(&f2, shard2, 2, logentry.Entry{LeaderTime: ids.StampOf(base), TTLOrigin: true, Mutations: []logentry.Mutation{logentry.TableDelete{Key: rk2}}}); err != nil {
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
	if err := c.CheckAndApply(&fMulti, shard2, 4, logentry.Entry{LeaderTime: ids.StampOf(base), TTLOrigin: true, Mutations: []logentry.Mutation{logentry.TableDelete{Key: rk1}, logentry.TableDelete{Key: rk2}}}); err != nil {
		t.Fatal(err)
	}
	if !checkInv(&fMulti, "TN-1", "multiple tenants") {
		t.Fatalf("multi-tenant violations = %+v, want TN-1", fMulti.Violations())
	}

	// Disallowed fence mutation and range delete -> TN-4 and TX-2.
	var fBad checkcore.Findings
	if err := c.CheckAndApply(&fBad, shard2, 5, logentry.Entry{
		LeaderTime: ids.StampOf(base),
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
			LeaderTime: ids.StampOf(base),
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
			LeaderTime: ids.StampOf(base),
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

func TestTTLCheckPostChunkUniqueCollisionsAndHandoff(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	past := base.Add(-time.Hour)
	future := base.Add(time.Hour)
	nullableTS, err := types.NullableOf(types.Of(types.Timestamp))
	if err != nil {
		t.Fatal(err)
	}
	nullableStr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}

	makeTable := func(setSQL string) *catalog.Table {
		tbl := catalog.NewTable(50)
		idCol := mustCol(t, tbl, "id", types.Of(types.Int64))
		mustCol(t, tbl, "row_exp", nullableTS)
		mustCol(t, tbl, "col_exp", nullableTS)
		uqCol := mustCol(t, tbl, "uq", nullableStr)
		if err := tbl.SetPrimaryKey("pk", []catalog.ColumnID{idCol}); err != nil {
			t.Fatal(err)
		}
		if _, err := tbl.AddUnique("u_uq", []catalog.ColumnID{uqCol}); err != nil {
			t.Fatal(err)
		}
		tbl.RowTTL = opt.Some(catalog.TableTTLSpec{Expr: catalog.Expression{SQL: "row_exp"}})
		posUQ, _ := tbl.ColumnIndex(uqCol)
		tbl.Columns[posUQ].TTL = opt.Some(catalog.ColumnTTLSpec{
			Expr:    catalog.Expression{SQL: "col_exp"},
			SetExpr: catalog.Expression{SQL: setSQL},
		})
		return tbl
	}

	t.Run("pre-existing unique collision rejected", func(t *testing.T) {
		tbl := makeTable("'dup'")
		c := NewChecker(sqlmodel.DefaultTenantLayout(), false)
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{
			LSN: 1,
			Mutations: []logentry.Mutation{
				mustDescPut(t, tbl),
				mustNamePut(t, catalog.PublicID, "t_uq_pre", catalog.KindTable, tbl.ID),
			},
		}, false); err != nil {
			t.Fatal(err)
		}
		rk1, _, m1, _, _, oldUQ1, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(1), types.Null(), makeTS(t, past), types.StringValue("a")})
		_, _, m2, _, _, _, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(2), types.Null(), makeTS(t, future), types.StringValue("dup")})
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 2, Mutations: slices.Concat(m1, m2)}, false); err != nil {
			t.Fatal(err)
		}
		_, newRV1, _, _, _, newUQ1, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(1), types.Null(), makeTS(t, past), types.StringValue("dup")})

		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: rk1, Value: newRV1},
				logentry.TableDelete{Key: oldUQ1},
				logentry.TablePut{Key: newUQ1, Value: nil},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "duplicate UNIQUE") {
			t.Fatalf("violations = %+v, want JB-5 duplicate UNIQUE collision", f.Violations())
		}
	})

	t.Run("intra-chunk unique collision rejected", func(t *testing.T) {
		tbl := makeTable("'x'")
		c := NewChecker(sqlmodel.DefaultTenantLayout(), false)
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{
			LSN: 1,
			Mutations: []logentry.Mutation{
				mustDescPut(t, tbl),
				mustNamePut(t, catalog.PublicID, "t_uq_intra", catalog.KindTable, tbl.ID),
			},
		}, false); err != nil {
			t.Fatal(err)
		}
		rk1, _, m1, _, _, oldUQ1, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(1), types.Null(), makeTS(t, past), types.StringValue("a")})
		rk2, _, m2, _, _, oldUQ2, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(2), types.Null(), makeTS(t, past), types.StringValue("b")})
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 2, Mutations: slices.Concat(m1, m2)}, false); err != nil {
			t.Fatal(err)
		}
		_, newRV1, _, _, _, newUQ1, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(1), types.Null(), makeTS(t, past), types.StringValue("x")})
		_, newRV2, _, _, _, newUQ2, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(2), types.Null(), makeTS(t, past), types.StringValue("x")})

		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: rk1, Value: newRV1},
				logentry.TableDelete{Key: oldUQ1},
				logentry.TablePut{Key: newUQ1, Value: nil},
				logentry.TablePut{Key: rk2, Value: newRV2},
				logentry.TableDelete{Key: oldUQ2},
				logentry.TablePut{Key: newUQ2, Value: nil},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "duplicate UNIQUE") {
			t.Fatalf("violations = %+v, want JB-5 duplicate UNIQUE for intra-chunk collision", f.Violations())
		}
	})

	t.Run("valid same-chunk unique handoff accepted", func(t *testing.T) {
		tbl := makeTable("'v'")
		c := NewChecker(sqlmodel.DefaultTenantLayout(), false)
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{
			LSN: 1,
			Mutations: []logentry.Mutation{
				mustDescPut(t, tbl),
				mustNamePut(t, catalog.PublicID, "t_uq_handoff", catalog.KindTable, tbl.ID),
			},
		}, false); err != nil {
			t.Fatal(err)
		}
		// Row 1 holds 'v' and expires via row TTL, freeing 'v' for row 2 in the same chunk.
		rk1, _, m1, _, _, oldUQ1, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(1), makeTS(t, past), types.Null(), types.StringValue("v")})
		rk2, _, m2, _, _, oldUQ2, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(2), types.Null(), makeTS(t, past), types.StringValue("z")})
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 2, Mutations: slices.Concat(m1, m2)}, false); err != nil {
			t.Fatal(err)
		}
		_, newRV2, _, _, _, newUQ2, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(2), types.Null(), makeTS(t, past), types.StringValue("v")})

		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TableDelete{Key: rk1},
				logentry.TableDelete{Key: oldUQ1},
				logentry.TablePut{Key: rk2, Value: newRV2},
				logentry.TableDelete{Key: oldUQ2},
				logentry.TablePut{Key: newUQ2, Value: nil},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) != 0 {
			t.Fatalf("unexpected violations on valid same-chunk unique handoff: %+v", f.Violations())
		}
	})

	t.Run("two distinct tenants holding same unique value accepted", func(t *testing.T) {
		layout := sqlmodel.DefaultTenantLayout()
		nt := &catalog.NominalType{ID: ids.ObjectID(layout.Base()), Base: types.Of(types.String), IsTenant: true}
		gType := types.NominalOf(types.NominalTarget{ID: nt.ID, Schema: catalog.PublicName, Name: sqlmodel.TenantTypeName, IsTenant: true}, types.Of(types.String))
		tbl := catalog.NewTable(51)
		gCol := mustCol(t, tbl, "g", gType)
		idCol := mustCol(t, tbl, "id", types.Of(types.Int64))
		mustCol(t, tbl, "col_exp", nullableTS)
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
			Expr:    catalog.Expression{SQL: "col_exp"},
			SetExpr: catalog.Expression{SQL: "'shared'"},
		})
		tn1, err := tenant.Parse(ids.TenantTypeID(nt.ID), "t1", "test")
		if err != nil {
			t.Fatal(err)
		}
		tn2, err := tenant.Parse(ids.TenantTypeID(nt.ID), "t2", "test")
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
				mustNamePut(t, catalog.PublicID, "t_uq_tn", catalog.KindTable, tbl.ID),
			},
		}, false); err != nil {
			t.Fatal(err)
		}
		rk1, _, m1, _, _, oldUQ1, _ := rowEntryMuts(t, tbl, tn1, 0, []types.Value{types.StringValue("t1"), types.Int64Value(1), makeTS(t, past), types.StringValue("a")})
		_, _, m2, _, _, _, _ := rowEntryMuts(t, tbl, tn2, 0, []types.Value{types.StringValue("t2"), types.Int64Value(1), makeTS(t, future), types.StringValue("shared")})
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 2, Mutations: slices.Concat(m1, m2)}, false); err != nil {
			t.Fatal(err)
		}
		_, newRV1, _, _, _, newUQ1, _ := rowEntryMuts(t, tbl, tn1, 0, []types.Value{types.StringValue("t1"), types.Int64Value(1), makeTS(t, past), types.StringValue("shared")})

		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: rk1, Value: newRV1},
				logentry.TableDelete{Key: oldUQ1},
				logentry.TablePut{Key: newUQ1, Value: nil},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) != 0 {
			t.Fatalf("unexpected violations for distinct tenants holding same unique value: %+v", f.Violations())
		}
	})
}

func TestTTLCheckPendingUniqueStages(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	past := base.Add(-time.Hour)
	future := base.Add(time.Hour)
	nullableTS, err := types.NullableOf(types.Of(types.Timestamp))
	if err != nil {
		t.Fatal(err)
	}
	nullableStr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	jid, err := ids.ParseJobID("01960000-0000-7000-8000-000000000002")
	if err != nil {
		t.Fatal(err)
	}

	makePendingTable := func(t *testing.T, id ids.ObjectID, writeOnly bool, withRowTTL bool, uqSetSQL string) *catalog.Table {
		t.Helper()
		tbl := catalog.NewTable(id)
		idCol := mustCol(t, tbl, "id", types.Of(types.Int64))
		mustCol(t, tbl, "row_exp", nullableTS)
		mustCol(t, tbl, "col_exp", nullableTS)
		tagCol := mustCol(t, tbl, "tag", types.Of(types.String))
		uqCol := mustCol(t, tbl, "uq", nullableStr)
		if err := tbl.SetPrimaryKey("pk", []catalog.ColumnID{idCol}); err != nil {
			t.Fatal(err)
		}
		if withRowTTL {
			tbl.RowTTL = opt.Some(catalog.TableTTLSpec{Expr: catalog.Expression{SQL: "row_exp"}})
		}
		posTag, _ := tbl.ColumnIndex(tagCol)
		tbl.Columns[posTag].TTL = opt.Some(catalog.ColumnTTLSpec{
			Expr:    catalog.Expression{SQL: "col_exp"},
			SetExpr: catalog.Expression{SQL: "'updated'"},
		})
		if uqSetSQL != "" {
			posUQ, _ := tbl.ColumnIndex(uqCol)
			tbl.Columns[posUQ].TTL = opt.Some(catalog.ColumnTTLSpec{
				Expr:    catalog.Expression{SQL: "col_exp"},
				SetExpr: catalog.Expression{SQL: uqSetSQL},
			})
		}
		tbl, berr := catalog.BeginOnlineDDL(tbl, jid, catalog.StartAddUnique{
			Name:       "u_pending",
			Columns:    []catalog.ColumnID{uqCol},
			KeyVersion: catalog.NewEntryKeyVersion,
		})
		if berr != nil {
			t.Fatal(berr)
		}
		if writeOnly {
			tbl, berr = catalog.PromoteToWriteOnly(tbl, jid)
			if berr != nil {
				t.Fatal(berr)
			}
		}
		return tbl
	}

	initChecker := func(t *testing.T, tbl *catalog.Table, name string, muts []logentry.Mutation) *Checker {
		t.Helper()
		c := NewChecker(sqlmodel.DefaultTenantLayout(), false)
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{
			LSN: 1,
			Mutations: []logentry.Mutation{
				mustDescPut(t, tbl),
				mustNamePut(t, catalog.PublicID, name, catalog.KindTable, tbl.ID),
			},
		}, false); err != nil {
			t.Fatal(err)
		}
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 2, Mutations: muts}, false); err != nil {
			t.Fatal(err)
		}
		return c
	}

	t.Run("StageWriteOnly with pre-existing duplicate rows allows updating another column", func(t *testing.T) {
		tbl := makePendingTable(t, 52, true, false, "")
		rk1, _, m1, _, _, _, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(1), types.Null(), makeTS(t, past), types.StringValue("old"), types.StringValue("dup")})
		_, _, m2, _, _, _, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(2), types.Null(), makeTS(t, future), types.StringValue("old"), types.StringValue("dup")})
		c := initChecker(t, tbl, "t_uq_wo", slices.Concat(m1, m2))
		_, newRV1, _ := encodeRowAndCells(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(1), types.Null(), makeTS(t, past), types.StringValue("updated"), types.StringValue("dup")})

		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: rk1, Value: newRV1}},
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) != 0 {
			t.Fatalf("unexpected violations for StageWriteOnly pre-existing duplicate: %+v", f.Violations())
		}
	})

	t.Run("StageDeleteOnly unchanged unique column keeps entry and rejects deleting it", func(t *testing.T) {
		tbl := makePendingTable(t, 53, false, false, "")
		rk1, _, m1, _, _, oldUQ1, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(1), types.Null(), makeTS(t, past), types.StringValue("old"), types.StringValue("d")})
		_, newRV1, _ := encodeRowAndCells(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(1), types.Null(), makeTS(t, past), types.StringValue("updated"), types.StringValue("d")})

		cKeep := initChecker(t, tbl, "t_uq_do_keep", m1)
		var fKeep checkcore.Findings
		if err := cKeep.CheckAndApply(&fKeep, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: rk1, Value: newRV1}},
		}); err != nil {
			t.Fatal(err)
		}
		if len(fKeep.Violations()) != 0 {
			t.Fatalf("unexpected violations when keeping StageDeleteOnly entry on unchanged update: %+v", fKeep.Violations())
		}

		cDel := initChecker(t, tbl, "t_uq_do_del", m1)
		var fDel checkcore.Findings
		if err := cDel.CheckAndApply(&fDel, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: rk1, Value: newRV1},
				logentry.TableDelete{Key: oldUQ1},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&fDel, "JB-5", "deletes unexpected entry key") {
			t.Fatalf("violations = %+v, want JB-5 deletes unexpected entry key", fDel.Violations())
		}
	})

	t.Run("StageDeleteOnly row delete requires deleting entry", func(t *testing.T) {
		tbl := makePendingTable(t, 54, false, true, "")
		rk1, _, m1, _, _, oldUQ1, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(1), makeTS(t, past), types.Null(), types.StringValue("old"), types.StringValue("d")})

		cValid := initChecker(t, tbl, "t_uq_do_rdel_ok", m1)
		var fValid checkcore.Findings
		if err := cValid.CheckAndApply(&fValid, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TableDelete{Key: rk1},
				logentry.TableDelete{Key: oldUQ1},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if len(fValid.Violations()) != 0 {
			t.Fatalf("unexpected violations when deleting StageDeleteOnly entry on row delete: %+v", fValid.Violations())
		}

		cMiss := initChecker(t, tbl, "t_uq_do_rdel_miss", m1)
		var fMiss checkcore.Findings
		if err := cMiss.CheckAndApply(&fMiss, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TableDelete{Key: rk1}},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&fMiss, "JB-5", "missing entry delete") {
			t.Fatalf("violations = %+v, want JB-5 missing entry delete on StageDeleteOnly row delete", fMiss.Violations())
		}
	})

	t.Run("StageDeleteOnly tuple change requires deleting old entry and forbids put", func(t *testing.T) {
		tbl := makePendingTable(t, 55, false, false, "'moved'")
		rk1, _, m1, _, _, oldUQ1, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(1), types.Null(), makeTS(t, past), types.StringValue("old"), types.StringValue("d")})
		_, newRV1, _, _, _, newUQ1, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(1), types.Null(), makeTS(t, past), types.StringValue("updated"), types.StringValue("moved")})

		cValid := initChecker(t, tbl, "t_uq_do_upd_ok", m1)
		var fValid checkcore.Findings
		if err := cValid.CheckAndApply(&fValid, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: rk1, Value: newRV1},
				logentry.TableDelete{Key: oldUQ1},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if len(fValid.Violations()) != 0 {
			t.Fatalf("unexpected violations when deleting old StageDeleteOnly entry on tuple change: %+v", fValid.Violations())
		}

		cMiss := initChecker(t, tbl, "t_uq_do_upd_miss", m1)
		var fMiss checkcore.Findings
		if err := cMiss.CheckAndApply(&fMiss, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: rk1, Value: newRV1}},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&fMiss, "JB-5", "missing entry delete") {
			t.Fatalf("violations = %+v, want JB-5 missing entry delete on StageDeleteOnly tuple change", fMiss.Violations())
		}

		cPut := initChecker(t, tbl, "t_uq_do_upd_put", m1)
		var fPut checkcore.Findings
		if err := cPut.CheckAndApply(&fPut, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: rk1, Value: newRV1},
				logentry.TableDelete{Key: oldUQ1},
				logentry.TablePut{Key: newUQ1, Value: nil},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&fPut, "JB-5", "unexpected entry put") {
			t.Fatalf("violations = %+v, want JB-5 unexpected entry put on StageDeleteOnly tuple change", fPut.Violations())
		}
	})

	t.Run("StageWriteOnly tuple change deletes old entry and puts new entry", func(t *testing.T) {
		tbl := makePendingTable(t, 56, true, false, "'moved'")
		rk1, _, m1, _, _, oldUQ1, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(1), types.Null(), makeTS(t, past), types.StringValue("old"), types.StringValue("d")})
		_, newRV1, _, _, _, newUQ1, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, []types.Value{types.Int64Value(1), types.Null(), makeTS(t, past), types.StringValue("updated"), types.StringValue("moved")})
		c := initChecker(t, tbl, "t_uq_wo_upd", m1)

		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: rk1, Value: newRV1},
				logentry.TableDelete{Key: oldUQ1},
				logentry.TablePut{Key: newUQ1, Value: nil},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) != 0 {
			t.Fatalf("unexpected violations on StageWriteOnly tuple change: %+v", f.Violations())
		}
	})
}

func TestTTLCheckEvalTimeGapWindow(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nullableTS, err := types.NullableOf(types.Of(types.Timestamp))
	if err != nil {
		t.Fatal(err)
	}

	tbl := catalog.NewTable(60)
	idCol := mustCol(t, tbl, "id", types.Of(types.Int64))
	mustCol(t, tbl, "row_exp", nullableTS)
	mustCol(t, tbl, "col1_exp", nullableTS)
	mustCol(t, tbl, "col2_exp", nullableTS)
	c1Col := mustCol(t, tbl, "c1", types.Of(types.String))
	c2Col := mustCol(t, tbl, "c2", types.Of(types.String))
	if err := tbl.SetPrimaryKey("pk", []catalog.ColumnID{idCol}); err != nil {
		t.Fatal(err)
	}
	tbl.RowTTL = opt.Some(catalog.TableTTLSpec{Expr: catalog.Expression{SQL: "row_exp"}})
	pos1, _ := tbl.ColumnIndex(c1Col)
	tbl.Columns[pos1].TTL = opt.Some(catalog.ColumnTTLSpec{Expr: catalog.Expression{SQL: "col1_exp"}, SetExpr: catalog.Expression{SQL: "'gone1'"}})
	pos2, _ := tbl.ColumnIndex(c2Col)
	tbl.Columns[pos2].TTL = opt.Some(catalog.ColumnTTLSpec{Expr: catalog.Expression{SQL: "col2_exp"}, SetExpr: catalog.Expression{SQL: "'gone2'"}})

	setup := func(t *testing.T, rows [][]types.Value) (*Checker, [][]byte) {
		t.Helper()
		c := NewChecker(sqlmodel.DefaultTenantLayout(), false)
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{
			LSN: 1,
			Mutations: []logentry.Mutation{
				mustDescPut(t, tbl),
				mustNamePut(t, catalog.PublicID, "t_gap", catalog.KindTable, tbl.ID),
			},
		}, false); err != nil {
			t.Fatal(err)
		}
		var muts []logentry.Mutation
		var rks [][]byte
		for _, vals := range rows {
			rk, _, rm, _, _, _, _ := rowEntryMuts(t, tbl, tenant.Key{}, 0, vals)
			rks = append(rks, rk)
			muts = append(muts, rm...)
		}
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 2, Mutations: muts}, false); err != nil {
			t.Fatal(err)
		}
		return c, rks
	}

	encodeVal := func(t *testing.T, vals []types.Value) []byte {
		t.Helper()
		_, rv, _ := encodeRowAndCells(t, tbl, tenant.Key{}, 0, vals)
		return rv
	}

	t.Run("column update with row deadline inside gap window accepted", func(t *testing.T) {
		rowExp := base.Add(-250 * time.Microsecond)
		col1Exp := base.Add(-2 * time.Millisecond)
		c, rks := setup(t, [][]types.Value{{
			types.Int64Value(1), makeTS(t, rowExp), makeTS(t, col1Exp), types.Null(), types.StringValue("a"), types.StringValue("b"),
		}})
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{logentry.TablePut{
				Key: rks[0],
				Value: encodeVal(t, []types.Value{
					types.Int64Value(1), makeTS(t, rowExp), makeTS(t, col1Exp), types.Null(), types.StringValue("gone1"), types.StringValue("b"),
				}),
			}},
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) != 0 {
			t.Fatalf("unexpected violations: %+v", f.Violations())
		}
	})

	t.Run("second column deadline inside gap window accepted", func(t *testing.T) {
		col1Exp := base.Add(-2 * time.Millisecond)
		col2Exp := base.Add(-250 * time.Microsecond)
		c, rks := setup(t, [][]types.Value{{
			types.Int64Value(1), types.Null(), makeTS(t, col1Exp), makeTS(t, col2Exp), types.StringValue("a"), types.StringValue("b"),
		}})
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{logentry.TablePut{
				Key: rks[0],
				Value: encodeVal(t, []types.Value{
					types.Int64Value(1), types.Null(), makeTS(t, col1Exp), makeTS(t, col2Exp), types.StringValue("gone1"), types.StringValue("b"),
				}),
			}},
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) != 0 {
			t.Fatalf("unexpected violations: %+v", f.Violations())
		}
	})

	t.Run("row deadline older than bounded window still flags precedence", func(t *testing.T) {
		for _, age := range []time.Duration{maxEvalTimeLag + time.Second, time.Hour} {
			rowExp := base.Add(-age)
			col1Exp := base.Add(-age - time.Second)
			c, rks := setup(t, [][]types.Value{{
				types.Int64Value(1), makeTS(t, rowExp), makeTS(t, col1Exp), types.Null(), types.StringValue("a"), types.StringValue("b"),
			}})
			var f checkcore.Findings
			if err := c.CheckAndApply(&f, shardmap.GlobalID, 3, logentry.Entry{
				LeaderTime: ids.StampOf(base),
				TTLOrigin:  true,
				Mutations: []logentry.Mutation{logentry.TablePut{
					Key: rks[0],
					Value: encodeVal(t, []types.Value{
						types.Int64Value(1), makeTS(t, rowExp), makeTS(t, col1Exp), types.Null(), types.StringValue("gone1"), types.StringValue("b"),
					}),
				}},
			}); err != nil {
				t.Fatal(err)
			}
			if !checkInv(&f, "JB-5", "TTLDelete") {
				t.Fatalf("age=%s violations = %+v, want JB-5 TTLDelete", age, f.Violations())
			}
		}
	})

	t.Run("delete with deadline after LeaderTime still rejected", func(t *testing.T) {
		rowExp := base.Add(time.Microsecond)
		c, rks := setup(t, [][]types.Value{{
			types.Int64Value(1), makeTS(t, rowExp), types.Null(), types.Null(), types.StringValue("a"), types.StringValue("b"),
		}})
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TableDelete{Key: rks[0]}},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "TTLNoChange") {
			t.Fatalf("violations = %+v, want JB-5 TTLNoChange", f.Violations())
		}
	})

	t.Run("candidate window with no common explaining time rejected", func(t *testing.T) {
		col1Exp := base.Add(-2 * time.Millisecond)
		col2Exp := base.Add(-250 * time.Microsecond)
		c, rks := setup(t, [][]types.Value{{
			types.Int64Value(1), types.Null(), makeTS(t, col1Exp), makeTS(t, col2Exp), types.StringValue("a"), types.StringValue("b"),
		}})
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{logentry.TablePut{
				Key: rks[0],
				Value: encodeVal(t, []types.Value{
					types.Int64Value(1), types.Null(), makeTS(t, col1Exp), makeTS(t, col2Exp), types.StringValue("a"), types.StringValue("gone2"),
				}),
			}},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "column \"c1\"") {
			t.Fatalf("violations = %+v, want JB-5 column c1 mismatch", f.Violations())
		}
	})

	t.Run("conflicting evaluation times across rows in one entry rejected", func(t *testing.T) {
		row1Exp := base.Add(-500 * time.Microsecond)
		col1Exp := base.Add(-2 * time.Millisecond)
		row2Exp := base.Add(-200 * time.Microsecond)
		c, rks := setup(t, [][]types.Value{
			{types.Int64Value(1), makeTS(t, row1Exp), makeTS(t, col1Exp), types.Null(), types.StringValue("a"), types.StringValue("b")},
			{types.Int64Value(2), makeTS(t, row2Exp), types.Null(), types.Null(), types.StringValue("c"), types.StringValue("d")},
		})
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TablePut{
					Key: rks[0],
					Value: encodeVal(t, []types.Value{
						types.Int64Value(1), makeTS(t, row1Exp), makeTS(t, col1Exp), types.Null(), types.StringValue("gone1"), types.StringValue("b"),
					}),
				},
				logentry.TableDelete{Key: rks[1]},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "TTLNoChange") && !checkInv(&f, "JB-5", "TTLDelete") {
			t.Fatalf("violations = %+v, want JB-5 for incompatible row evaluation times", f.Violations())
		}
	})
}

func TestTTLCheckLinkFoldSharedRefLSNNullAndDangling(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	past := base.Add(-time.Hour)
	future := base.Add(24 * time.Hour)
	nullableInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	layout := sqlmodel.DefaultTenantLayout()
	nt := &catalog.NominalType{ID: ids.ObjectID(layout.Base()), Base: types.Of(types.String), IsTenant: true}
	gType := types.NominalOf(types.NominalTarget{ID: nt.ID, Schema: catalog.PublicName, Name: sqlmodel.TenantTypeName, IsTenant: true}, types.Of(types.String))

	plans := catalog.NewTable(70)
	plans.Shared = true
	pID := mustCol(t, plans, "id", types.Of(types.Int64))
	mustCol(t, plans, "exp", types.Of(types.Timestamp))
	if err := plans.SetPrimaryKey("pk", []catalog.ColumnID{pID}); err != nil {
		t.Fatal(err)
	}

	items := catalog.NewTable(71)
	gCol := mustCol(t, items, "g", gType)
	iID := mustCol(t, items, "id", types.Of(types.Int64))
	linkCol := mustCol(t, items, "plan_id", nullableInt)
	items.TenantColumn = gCol
	items.TenantType = ids.TenantTypeID(nt.ID)
	if err := items.SetPrimaryKey("pk", []catalog.ColumnID{iID}); err != nil {
		t.Fatal(err)
	}
	items.Links = []catalog.Link{{
		ID:           1,
		Name:         "plan",
		Columns:      []catalog.ColumnID{linkCol},
		TargetTable:  plans.ID,
		TargetSchema: catalog.PublicName,
		TargetName:   "plans",
		Enforced:     false,
	}}
	items.MaxLinkID = 1
	items.RowTTL = opt.Some(catalog.TableTTLSpec{Expr: catalog.Expression{SQL: "plan.exp"}})

	tn1, err := tenant.Parse(ids.TenantTypeID(nt.ID), "t1", "test")
	if err != nil {
		t.Fatal(err)
	}
	shard1 := ids.ShardID("shard_1")

	setup := func(t *testing.T, planIDVal types.Value) (*Checker, []byte) {
		t.Helper()
		c := NewChecker(layout, true)
		if err := c.Observe(shardmap.MetaID, logentry.Entry{
			LSN: 1,
			Mutations: []logentry.Mutation{
				mustDescPut(t, nt),
				mustNamePut(t, catalog.PublicID, sqlmodel.TenantTypeName, catalog.KindType, nt.ID),
				mustDescPut(t, plans),
				mustNamePut(t, catalog.PublicID, "plans", catalog.KindTable, plans.ID),
				mustDescPut(t, items),
				mustNamePut(t, catalog.PublicID, "items", catalog.KindTable, items.ID),
			},
		}, false); err != nil {
			t.Fatal(err)
		}
		// Global LSN 1: parent plan 10 is expired.
		_, _, pPastMuts, _, _, _, _ := rowEntryMuts(t, plans, tenant.Key{}, 0, []types.Value{types.Int64Value(10), makeTS(t, past)})
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 1, Mutations: pPastMuts}, false); err != nil {
			t.Fatal(err)
		}
		// Global LSN 2: parent plan 10 moves to the future.
		_, _, pFutMuts, _, _, _, _ := rowEntryMuts(t, plans, tenant.Key{}, 0, []types.Value{types.Int64Value(10), makeTS(t, future)})
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 2, Mutations: pFutMuts}, false); err != nil {
			t.Fatal(err)
		}
		itemRK, _, iMuts, _, _, _, _ := rowEntryMuts(t, items, tn1, 0, []types.Value{types.StringValue("t1"), types.Int64Value(1), planIDVal})
		if err := c.Observe(shard1, logentry.Entry{LSN: 1, Mutations: iMuts}, false); err != nil {
			t.Fatal(err)
		}
		return c, itemRK
	}

	t.Run("expired SHARED parent at RefLSN passes despite future commit at RefLSN+1", func(t *testing.T) {
		c, itemRK := setup(t, types.Int64Value(10))
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shard1, 2, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			RefLSN:     opt.Some[logentry.LSN](1),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TableDelete{Key: itemRK}},
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) != 0 {
			t.Fatalf("unexpected violations at RefLSN=1: %+v", f.Violations())
		}
	})

	t.Run("future SHARED parent at RefLSN flags JB-5", func(t *testing.T) {
		c, itemRK := setup(t, types.Int64Value(10))
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shard1, 2, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			RefLSN:     opt.Some[logentry.LSN](2),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TableDelete{Key: itemRK}},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "TTLNoChange") {
			t.Fatalf("violations = %+v, want JB-5 TTLNoChange", f.Violations())
		}
	})

	t.Run("deleted SHARED parent via delete range honors RefLSN", func(t *testing.T) {
		newWithDeleteRange := func(t *testing.T) (*Checker, []byte) {
			t.Helper()
			c := NewChecker(layout, true)
			if err := c.Observe(shardmap.MetaID, logentry.Entry{
				LSN: 1,
				Mutations: []logentry.Mutation{
					mustDescPut(t, nt),
					mustNamePut(t, catalog.PublicID, sqlmodel.TenantTypeName, catalog.KindType, nt.ID),
					mustDescPut(t, plans),
					mustNamePut(t, catalog.PublicID, "plans", catalog.KindTable, plans.ID),
					mustDescPut(t, items),
					mustNamePut(t, catalog.PublicID, "items", catalog.KindTable, items.ID),
				},
			}, false); err != nil {
				t.Fatal(err)
			}
			// Global LSN 1: parent plan 10 is expired.
			_, _, pPastMuts, _, _, _, _ := rowEntryMuts(t, plans, tenant.Key{}, 0, []types.Value{types.Int64Value(10), makeTS(t, past)})
			if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 1, Mutations: pPastMuts}, false); err != nil {
				t.Fatal(err)
			}
			// Global LSN 2 deletes all rows of plans via range delete directly from expired state.
			if err := c.Observe(shardmap.GlobalID, logentry.Entry{
				LSN:       2,
				Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: keys.TableRow.Tag(), Upper: []byte{keys.TableRow.Tag()[0] + 1}}},
			}, false); err != nil {
				t.Fatal(err)
			}
			itemRK, _, iMuts, _, _, _, _ := rowEntryMuts(t, items, tn1, 0, []types.Value{types.StringValue("t1"), types.Int64Value(1), types.Int64Value(10)})
			if err := c.Observe(shard1, logentry.Entry{LSN: 1, Mutations: iMuts}, false); err != nil {
				t.Fatal(err)
			}
			return c, itemRK
		}
		c, itemRK := newWithDeleteRange(t)
		var fAt1 checkcore.Findings
		if err := c.CheckAndApply(&fAt1, shard1, 2, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			RefLSN:     opt.Some[logentry.LSN](1),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TableDelete{Key: itemRK}},
		}); err != nil {
			t.Fatal(err)
		}
		if len(fAt1.Violations()) != 0 {
			t.Fatalf("unexpected violations at RefLSN=1 after later delete range: %+v", fAt1.Violations())
		}
		// At RefLSN=2 the parent row was deleted by the range delete, so deleting the child flags JB-5.
		c2, itemRK2 := newWithDeleteRange(t)
		var fAt2 checkcore.Findings
		if err := c2.CheckAndApply(&fAt2, shard1, 2, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			RefLSN:     opt.Some[logentry.LSN](2),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TableDelete{Key: itemRK2}},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&fAt2, "JB-5", "TTLNoChange") {
			t.Fatalf("violations at RefLSN=2 = %+v, want JB-5 TTLNoChange", fAt2.Violations())
		}
	})

	t.Run("SHARED parent with big cell, version gap, and single-row delete honors RefLSN", func(t *testing.T) {
		plansBig := catalog.NewTable(72)
		plansBig.Shared = true
		pbID := mustCol(t, plansBig, "id", types.Of(types.Int64))
		mustCol(t, plansBig, "exp", types.Of(types.Timestamp))
		pbBig := mustCol(t, plansBig, "note", types.Of(types.String))
		if err := plansBig.SetPrimaryKey("pk", []catalog.ColumnID{pbID}); err != nil {
			t.Fatal(err)
		}
		itemsBig := catalog.NewTable(73)
		igCol := mustCol(t, itemsBig, "g", gType)
		iiID := mustCol(t, itemsBig, "id", types.Of(types.Int64))
		iLinkCol := mustCol(t, itemsBig, "plan_id", nullableInt)
		itemsBig.TenantColumn = igCol
		itemsBig.TenantType = ids.TenantTypeID(nt.ID)
		if err := itemsBig.SetPrimaryKey("pk", []catalog.ColumnID{iiID}); err != nil {
			t.Fatal(err)
		}
		itemsBig.Links = []catalog.Link{{
			ID:           1,
			Name:         "plan",
			Columns:      []catalog.ColumnID{iLinkCol},
			TargetTable:  plansBig.ID,
			TargetSchema: catalog.PublicName,
			TargetName:   "plans_big",
			Enforced:     false,
		}}
		itemsBig.MaxLinkID = 1
		itemsBig.RowTTL = opt.Some(catalog.TableTTLSpec{Expr: catalog.Expression{SQL: "plan.exp"}})

		big1 := strings.Repeat("a", 700)
		big2 := strings.Repeat("b", 700)
		big3 := strings.Repeat("c", 700)
		newBig := func(t *testing.T) (*Checker, []byte) {
			t.Helper()
			c := NewChecker(layout, true)
			if err := c.Observe(shardmap.MetaID, logentry.Entry{
				LSN: 1,
				Mutations: []logentry.Mutation{
					mustDescPut(t, nt),
					mustNamePut(t, catalog.PublicID, sqlmodel.TenantTypeName, catalog.KindType, nt.ID),
					mustDescPut(t, plansBig),
					mustNamePut(t, catalog.PublicID, "plans_big", catalog.KindTable, plansBig.ID),
					mustDescPut(t, itemsBig),
					mustNamePut(t, catalog.PublicID, "items_big", catalog.KindTable, itemsBig.ID),
				},
			}, false); err != nil {
				t.Fatal(err)
			}
			pbRK, _, m1, _, _, _, _ := rowEntryMuts(t, plansBig, tenant.Key{}, 0, []types.Value{types.Int64Value(10), makeTS(t, past), types.StringValue(big1)})
			if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 1, Mutations: m1}, false); err != nil {
				t.Fatal(err)
			}
			_, _, m3, _, _, _, _ := rowEntryMuts(t, plansBig, tenant.Key{}, 0, []types.Value{types.Int64Value(10), makeTS(t, future), types.StringValue(big2)})
			if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 3, Mutations: m3}, false); err != nil {
				t.Fatal(err)
			}
			_, _, m5, _, _, _, _ := rowEntryMuts(t, plansBig, tenant.Key{}, 0, []types.Value{types.Int64Value(10), makeTS(t, past), types.StringValue(big3)})
			if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 5, Mutations: m5}, false); err != nil {
				t.Fatal(err)
			}
			ck, err := rowvalue.CellKey(pbRK, uint32(pbBig))
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Observe(shardmap.GlobalID, logentry.Entry{
				LSN: 7,
				Mutations: []logentry.Mutation{
					logentry.TableDelete{Key: pbRK},
					logentry.TableDelete{Key: ck},
				},
			}, false); err != nil {
				t.Fatal(err)
			}
			itemRK, _, iMuts, _, _, _, _ := rowEntryMuts(t, itemsBig, tn1, 0, []types.Value{types.StringValue("t1"), types.Int64Value(1), types.Int64Value(10)})
			if err := c.Observe(shard1, logentry.Entry{LSN: 1, Mutations: iMuts}, false); err != nil {
				t.Fatal(err)
			}
			return c, itemRK
		}

		// RefLSN=2 falls strictly between Global LSN 1 (expired with 0x2c cell) and LSN 3 (future).
		cGap, itemRKGap := newBig(t)
		var fGap checkcore.Findings
		if err := cGap.CheckAndApply(&fGap, shard1, 2, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			RefLSN:     opt.Some[logentry.LSN](2),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TableDelete{Key: itemRKGap}},
		}); err != nil {
			t.Fatalf("CheckAndApply at RefLSN=2 failed: %v", err)
		}
		if len(fGap.Violations()) != 0 {
			t.Fatalf("unexpected violations at RefLSN=2: %+v", fGap.Violations())
		}

		// RefLSN=7 sees the single-row Global delete of the expired LSN 5 row.
		cDel, itemRKDel := newBig(t)
		var fDel checkcore.Findings
		if err := cDel.CheckAndApply(&fDel, shard1, 2, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			RefLSN:     opt.Some[logentry.LSN](7),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TableDelete{Key: itemRKDel}},
		}); err != nil {
			t.Fatalf("CheckAndApply at RefLSN=7 failed: %v", err)
		}
		if !checkInv(&fDel, "JB-5", "TTLNoChange") {
			t.Fatalf("violations at RefLSN=7 = %+v, want JB-5 TTLNoChange after single-row Global delete", fDel.Violations())
		}
	})

	t.Run("NULL link flags JB-5", func(t *testing.T) {
		c, itemRK := setup(t, types.Null())
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shard1, 2, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			RefLSN:     opt.Some[logentry.LSN](1),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TableDelete{Key: itemRK}},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "TTLNoChange") {
			t.Fatalf("violations = %+v, want JB-5 TTLNoChange for NULL link", f.Violations())
		}
	})

	t.Run("dangling non-enforced link flags JB-5", func(t *testing.T) {
		c, itemRK := setup(t, types.Int64Value(999))
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shard1, 2, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			RefLSN:     opt.Some[logentry.LSN](1),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TableDelete{Key: itemRK}},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "TTLNoChange") {
			t.Fatalf("violations = %+v, want JB-5 TTLNoChange for dangling link", f.Violations())
		}
	})
}

func TestTTLCheckStructuralAndEntryDeltaGuards(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	past := base.Add(-time.Hour)
	nullableStr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}

	tbl1 := catalog.NewTable(80)
	id1 := mustCol(t, tbl1, "id", types.Of(types.Int64))
	mustCol(t, tbl1, "exp", types.Of(types.Timestamp))
	tag1 := mustCol(t, tbl1, "tag", types.Of(types.String))
	uq1 := mustCol(t, tbl1, "uq", nullableStr)
	if err := tbl1.SetPrimaryKey("pk", []catalog.ColumnID{id1}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl1.AddUnique("u_uq", []catalog.ColumnID{uq1}); err != nil {
		t.Fatal(err)
	}
	tbl1.Indexes = []catalog.Index{{ID: 1, Column: tag1, Stage: catalog.StagePublic, KeyVersion: catalog.NewEntryKeyVersion}}
	tbl1.MaxIndexID = 1
	posTag1, _ := tbl1.ColumnIndex(tag1)
	tbl1.Columns[posTag1].TTL = opt.Some(catalog.ColumnTTLSpec{Expr: catalog.Expression{SQL: "exp"}, SetExpr: catalog.Expression{SQL: "'gone'"}})
	posUQ1, _ := tbl1.ColumnIndex(uq1)
	tbl1.Columns[posUQ1].TTL = opt.Some(catalog.ColumnTTLSpec{Expr: catalog.Expression{SQL: "exp"}, SetExpr: catalog.Expression{SQL: "'new_uq'"}})

	tbl2 := catalog.NewTable(81)
	id2 := mustCol(t, tbl2, "id", types.Of(types.Int64))
	mustCol(t, tbl2, "exp", types.Of(types.Timestamp))
	if err := tbl2.SetPrimaryKey("pk", []catalog.ColumnID{id2}); err != nil {
		t.Fatal(err)
	}
	tbl2.RowTTL = opt.Some(catalog.TableTTLSpec{Expr: catalog.Expression{SQL: "exp"}})

	setup := func(t *testing.T) (c *Checker, rk1, rk2, oldFwd, oldRev, oldUQ []byte, newRV1, newFwd, newRev, newUQ []byte) {
		t.Helper()
		c = NewChecker(sqlmodel.DefaultTenantLayout(), false)
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{
			LSN: 1,
			Mutations: []logentry.Mutation{
				mustDescPut(t, tbl1),
				mustNamePut(t, catalog.PublicID, "t1", catalog.KindTable, tbl1.ID),
				mustDescPut(t, tbl2),
				mustNamePut(t, catalog.PublicID, "t2", catalog.KindTable, tbl2.ID),
			},
		}, false); err != nil {
			t.Fatal(err)
		}
		var m1, m2 []logentry.Mutation
		rk1, _, m1, oldFwd, oldRev, oldUQ, _ = rowEntryMuts(t, tbl1, tenant.Key{}, 1, []types.Value{types.Int64Value(1), makeTS(t, past), types.StringValue("a"), types.StringValue("old_uq")})
		rk2, _, m2, _, _, _, _ = rowEntryMuts(t, tbl2, tenant.Key{}, 0, []types.Value{types.Int64Value(2), makeTS(t, past)})
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 2, Mutations: slices.Concat(m1, m2)}, false); err != nil {
			t.Fatal(err)
		}
		_, newRV1, _, newFwd, newRev, newUQ, _ = rowEntryMuts(t, tbl1, tenant.Key{}, 1, []types.Value{types.Int64Value(1), makeTS(t, past), types.StringValue("gone"), types.StringValue("new_uq")})
		return c, rk1, rk2, oldFwd, oldRev, oldUQ, newRV1, newFwd, newRev, newUQ
	}

	validUpdMuts := func(rk1, oldFwd, oldRev, oldUQ, newRV1, newFwd, newRev, newUQ []byte) []logentry.Mutation {
		chunk, err := bitmap.ApplyChunk(nil, []uint16{tablekey.BitmapChunkOffset(1)}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return []logentry.Mutation{
			logentry.TablePut{Key: rk1, Value: newRV1},
			logentry.TableDelete{Key: oldFwd},
			logentry.TableDelete{Key: oldRev},
			logentry.TableDelete{Key: oldUQ},
			logentry.TablePut{Key: newFwd, Value: chunk},
			logentry.TablePut{Key: newRev, Value: []byte{0}},
			logentry.TablePut{Key: newUQ, Value: nil},
		}
	}

	run := func(t *testing.T, muts []logentry.Mutation) *checkcore.Findings {
		t.Helper()
		c, _, _, _, _, _, _, _, _, _ := setup(t)
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 3, logentry.Entry{LeaderTime: ids.StampOf(base), TTLOrigin: true, Mutations: muts}); err != nil {
			t.Fatal(err)
		}
		return &f
	}

	t.Run("disallowed key put", func(t *testing.T) {
		f := run(t, []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: []byte{1}}})
		if !checkInv(f, "TX-2", "writes disallowed key") {
			t.Fatalf("violations = %+v, want TX-2 writes disallowed key", f.Violations())
		}
	})

	t.Run("disallowed key delete", func(t *testing.T) {
		f := run(t, []logentry.Mutation{logentry.TableDelete{Key: keyspace.ControlStateKey()}})
		if !checkInv(f, "TX-2", "deletes disallowed key") {
			t.Fatalf("violations = %+v, want TX-2 deletes disallowed key", f.Violations())
		}
	})

	t.Run("disallowed StreamDelete", func(t *testing.T) {
		f := run(t, []logentry.Mutation{logentry.StreamDelete{Stream: 20, Drop: true}})
		if !checkInv(f, "TX-2", "StreamDelete") {
			t.Fatalf("violations = %+v, want TX-2 StreamDelete", f.Violations())
		}
	})

	t.Run("zero rows with entry mutation", func(t *testing.T) {
		_, _, _, oldFwd, _, _, _, _, _, _ := setup(t)
		f := run(t, []logentry.Mutation{logentry.TableDelete{Key: oldFwd}})
		if !checkInv(f, "JB-5", "without mutating any table row") {
			t.Fatalf("violations = %+v, want JB-5 without mutating any table row", f.Violations())
		}
	})

	t.Run("unknown table", func(t *testing.T) {
		ghost := catalog.NewTable(999)
		gid := mustCol(t, ghost, "id", types.Of(types.Int64))
		if err := ghost.SetPrimaryKey("pk", []catalog.ColumnID{gid}); err != nil {
			t.Fatal(err)
		}
		ghostRK, _, _, _, _, _, _ := rowEntryMuts(t, ghost, tenant.Key{}, 0, []types.Value{types.Int64Value(1)})
		f := run(t, []logentry.Mutation{logentry.TableDelete{Key: ghostRK}})
		if !checkInv(f, "JB-5", "unknown table") {
			t.Fatalf("violations = %+v, want JB-5 unknown table", f.Violations())
		}
	})

	t.Run("mixed tables", func(t *testing.T) {
		_, rk1, rk2, _, _, _, _, _, _, _ := setup(t)
		f := run(t, []logentry.Mutation{logentry.TableDelete{Key: rk1}, logentry.TableDelete{Key: rk2}})
		if !checkInv(f, "JB-5", "mixes rows from tables") {
			t.Fatalf("violations = %+v, want JB-5 mixes rows from tables", f.Violations())
		}
	})

	t.Run("missing pre-image row", func(t *testing.T) {
		ghostRK, _, _, _, _, _, _ := rowEntryMuts(t, tbl2, tenant.Key{}, 0, []types.Value{types.Int64Value(404), makeTS(t, past)})
		f := run(t, []logentry.Mutation{logentry.TableDelete{Key: ghostRK}})
		if !checkInv(f, "JB-5", "does not exist in pre-commit state") {
			t.Fatalf("violations = %+v, want JB-5 missing pre-image row", f.Violations())
		}
	})

	t.Run("changed row_id", func(t *testing.T) {
		c, rk1, _, oldFwd, oldRev, oldUQ, _, _, _, newUQ := setup(t)
		_, rvWrongID, _, newFwd2, newRev2, _, _ := rowEntryMuts(t, tbl1, tenant.Key{}, 2, []types.Value{types.Int64Value(1), makeTS(t, past), types.StringValue("gone"), types.StringValue("new_uq")})
		chunk2, err := bitmap.ApplyChunk(nil, []uint16{tablekey.BitmapChunkOffset(2)}, nil)
		if err != nil {
			t.Fatal(err)
		}
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 3, logentry.Entry{
			LeaderTime: ids.StampOf(base),
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: rk1, Value: rvWrongID},
				logentry.TableDelete{Key: oldFwd},
				logentry.TableDelete{Key: oldRev},
				logentry.TableDelete{Key: oldUQ},
				logentry.TablePut{Key: newFwd2, Value: chunk2},
				logentry.TablePut{Key: newRev2, Value: []byte{0}},
				logentry.TablePut{Key: newUQ, Value: nil},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "changed row_id") {
			t.Fatalf("violations = %+v, want JB-5 changed row_id", f.Violations())
		}
	})

	t.Run("stream metadata without StreamAppend", func(t *testing.T) {
		_, _, rk2, _, _, _, _, _, _, _ := setup(t)
		metaKey := append(slices.Clone(keys.StreamMeta.Tag()), 1)
		f := run(t, []logentry.Mutation{
			logentry.TableDelete{Key: rk2},
			logentry.TablePut{Key: metaKey, Value: []byte{1}},
		})
		if !checkInv(f, "JB-5", "without emitting any StreamAppend") {
			t.Fatalf("violations = %+v, want JB-5 stream metadata without StreamAppend", f.Violations())
		}
	})

	t.Run("missing unique_entry put", func(t *testing.T) {
		_, rk1, _, oldFwd, oldRev, oldUQ, newRV1, newFwd, newRev, newUQ := setup(t)
		baseMuts := validUpdMuts(rk1, oldFwd, oldRev, oldUQ, newRV1, newFwd, newRev, newUQ)
		muts := slices.DeleteFunc(baseMuts, func(m logentry.Mutation) bool {
			p, ok := m.(logentry.TablePut)
			return ok && bytes.Equal(p.Key, newUQ)
		})
		f := run(t, muts)
		if !checkInv(f, "JB-5", "missing unique_entry put") {
			t.Fatalf("violations = %+v, want JB-5 missing unique_entry put", f.Violations())
		}
	})

	t.Run("missing bitmap entry put", func(t *testing.T) {
		_, rk1, _, oldFwd, oldRev, oldUQ, newRV1, newFwd, newRev, newUQ := setup(t)
		baseMuts := validUpdMuts(rk1, oldFwd, oldRev, oldUQ, newRV1, newFwd, newRev, newUQ)
		muts := slices.DeleteFunc(baseMuts, func(m logentry.Mutation) bool {
			p, ok := m.(logentry.TablePut)
			return ok && bytes.Equal(p.Key, newFwd)
		})
		f := run(t, muts)
		if !checkInv(f, "JB-5", "missing entry put") {
			t.Fatalf("violations = %+v, want JB-5 missing entry put", f.Violations())
		}
	})

	t.Run("wrong bitmap entry put bytes", func(t *testing.T) {
		_, rk1, _, oldFwd, oldRev, oldUQ, newRV1, newFwd, newRev, newUQ := setup(t)
		muts := validUpdMuts(rk1, oldFwd, oldRev, oldUQ, newRV1, newFwd, newRev, newUQ)
		for i, m := range muts {
			if p, ok := m.(logentry.TablePut); ok && bytes.Equal(p.Key, newFwd) {
				muts[i] = logentry.TablePut{Key: newFwd, Value: []byte{0xff, 0xff}}
			}
		}
		f := run(t, muts)
		if !checkInv(f, "JB-5", "want ") {
			t.Fatalf("violations = %+v, want JB-5 wrong entry put bytes", f.Violations())
		}
	})

	t.Run("unexpected entry put", func(t *testing.T) {
		_, rk1, _, oldFwd, oldRev, oldUQ, newRV1, newFwd, newRev, newUQ := setup(t)
		muts := validUpdMuts(rk1, oldFwd, oldRev, oldUQ, newRV1, newFwd, newRev, newUQ)
		extraKey := append(slices.Clone(keys.UniqueEntry.Tag()), 0xaa)
		muts = append(muts, logentry.TablePut{Key: extraKey, Value: nil})
		f := run(t, muts)
		if !checkInv(f, "JB-5", "unexpected entry put") {
			t.Fatalf("violations = %+v, want JB-5 unexpected entry put", f.Violations())
		}
	})

	t.Run("unexpected entry delete", func(t *testing.T) {
		_, rk1, _, oldFwd, oldRev, oldUQ, newRV1, newFwd, newRev, newUQ := setup(t)
		muts := validUpdMuts(rk1, oldFwd, oldRev, oldUQ, newRV1, newFwd, newRev, newUQ)
		extraKey := append(slices.Clone(keys.UniqueEntry.Tag()), 0xbb)
		muts = append(muts, logentry.TableDelete{Key: extraKey})
		f := run(t, muts)
		if !checkInv(f, "JB-5", "deletes unexpected entry key") {
			t.Fatalf("violations = %+v, want JB-5 deletes unexpected entry key", f.Violations())
		}
	})
}

func TestTTLCheckEventKeyDeterministicOrder(t *testing.T) {
	c := NewChecker(sqlmodel.DefaultTenantLayout(), false)
	stream := &catalog.Stream{
		ID:     90,
		OnFull: catalog.OnFullReject,
		Schema: catalog.EventSchema{
			ColumnSchema: catalog.ColumnSchema{
				Columns:     []catalog.Column{catalog.NewColumn(1, mustColName(t, "k"), types.Of(types.String))},
				MaxColumnID: 1,
			},
		},
	}
	c.streams[stream.ID] = stream
	mkEv := func(hasOrd bool, ord string) []byte {
		t.Helper()
		b, err := codec.EncodeEventColumns(stream.Schema.Columns, []types.Value{types.StringValue("x")})
		if err != nil {
			t.Fatal(err)
		}
		ev := logentry.StreamEvent{
			EventID:        [16]byte{1},
			Seq:            1,
			Payload:        logentry.NewEventBytes(b),
			HasOrderingKey: hasOrd,
			OrderingKey:    logentry.NewEventText(ord),
		}
		raw, err := logentry.EncodeStreamEvent(ev)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	if got := cmpOptString(opt.None[string](), opt.Some("")); got >= 0 {
		t.Fatalf("cmpOptString(None, Some(\"\")) = %d, want < 0", got)
	}
	if got := cmpOptString(opt.Some(""), opt.None[string]()); got <= 0 {
		t.Fatalf("cmpOptString(Some(\"\"), None) = %d, want > 0", got)
	}
	if got := cmpOptString(opt.Some(""), opt.Some("")); got != 0 {
		t.Fatalf("cmpOptString(Some(\"\"), Some(\"\")) = %d, want 0", got)
	}
	// None and Some("") are distinct event keys.
	want := []eventKey{{targetID: stream.ID, cols: "k=\"x\""}}
	pe := parsedTTLEntry{
		streamAppends: []logentry.StreamAppend{{
			Stream:   logentry.StreamID(stream.ID),
			Position: 1,
			Events:   [][]byte{mkEv(true, "")},
		}},
	}
	var f checkcore.Findings
	if err := c.checkEmits(&f, shardmap.GlobalID, 1, pe, want); err != nil {
		t.Fatal(err)
	}
	vs := f.Violations()
	if len(vs) != 2 || !strings.Contains(vs[0].Message, "missing 1") || !strings.Contains(vs[1].Message, "unexpected") {
		t.Fatalf("violations = %+v, want [missing, unexpected] distinguishing None from Some(\"\")", vs)
	}
}
