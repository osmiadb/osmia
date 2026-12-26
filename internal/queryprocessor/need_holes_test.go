package queryprocessor

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func TestHoleMemorySizeMatchesDecodedValueForEveryType(t *testing.T) {
	decType, err := decimal.Parse("123.45")
	if err != nil {
		t.Fatal(err)
	}
	jsonDoc, jerr := jsonvalue.Parse(`{"k":[1,true,"abc"],"z":null}`)
	if jerr != nil {
		t.Fatal(jerr)
	}
	u := uuid.MustParse("018f2b1c-4d5e-7f8a-9b0c-1d2e3f4a5b6c")
	ts, _ := timeval.TimestampFromMicros(1700000000123456)
	dt, _ := timeval.DateFromDays(19600)
	iv, _ := timeval.IntervalFromMicros(987654321)

	arrType := typestest.Must(types.ArrayOf(types.Of(types.String)))
	mapType := typestest.Must(types.MapOf(types.Of(types.String), types.Of(types.Int64)))
	mapVal, err := types.MapValue(
		[]types.Value{types.StringValue("a"), types.StringValue("bb")},
		[]types.Value{types.Int64Value(1), types.Int64Value(2)},
	)
	if err != nil {
		t.Fatal(err)
	}
	structBefore, lastFID, err := typestest.Must(types.StructOf([]types.Field{
		{Name: "keep", Type: types.Of(types.String)},
		{Name: "drop", Type: types.Of(types.String)},
	})).GiveFieldIDs(0)
	if err != nil {
		t.Fatal(err)
	}
	structAfter, err := structBefore.DropStructField([]string{"drop"})
	if err != nil {
		t.Fatal(err)
	}
	structAfter, lastFID, err = structAfter.AddStructField([]string{"added"}, typestest.Nullable(types.Of(types.Int64)), lastFID)
	if err != nil {
		t.Fatal(err)
	}
	nomType := types.NominalOf(types.NominalTarget{ID: 500, Schema: "public", Name: "tag"}, types.Of(types.String))
	tenType := types.NominalOf(types.NominalTarget{ID: 501, Schema: "public", Name: "tid", IsTenant: true}, types.Of(types.String))

	def := catalog.NewTable(401)
	specs := []struct {
		name string
		typ  types.Type
		val  types.Value
	}{
		{"id", types.Of(types.Int64), types.Int64Value(1)},
		{"c_null", typestest.Nullable(types.Of(types.String)), types.Null()},
		{"c_bool", types.Of(types.Bool), types.BoolValue(true)},
		{"c_int64", types.Of(types.Int64), types.Int64Value(-42)},
		{"c_uint64", types.Of(types.Uint64), types.Uint64Value(999)},
		{"c_float64", types.Of(types.Float64), types.Float64Value(3.5)},
		{"c_decimal", typestest.Must(types.DecimalOf(10, 2)), types.DecimalValue(decType)},
		{"c_string", types.Of(types.String), types.StringValue("hello world")},
		{"c_bytes", types.Of(types.Bytes), types.BytesValue("\x00\x01\x02\xff")},
		{"c_uuid", types.Of(types.UUID), types.UUIDValue(u)},
		{"c_ts", types.Of(types.Timestamp), types.TimestampValue(ts)},
		{"c_date", types.Of(types.Date), types.DateValue(dt)},
		{"c_interval", types.Of(types.Interval), types.IntervalValue(iv)},
		{"c_json", types.Of(types.JSON), types.JSONValue(jsonDoc)},
		{"c_array", arrType, types.ArrayValue([]types.Value{types.StringValue("one"), types.StringValue("two")})},
		{"c_map", mapType, mapVal},
		{"c_struct", structBefore, types.StructValue([]types.Value{types.StringValue("kept"), types.StringValue("dropped-bytes")})},
		{"c_nominal", nomType, types.StringValue("alpha")},
		{"c_tenant", tenType, types.StringValue("acme")},
	}
	vals := make([]types.Value, len(specs))
	structPos := -1
	for i, s := range specs {
		if _, err := def.AddColumn(s.name, s.typ); err != nil {
			t.Fatal(err)
		}
		if s.name == "c_struct" {
			structPos = i
			def.Columns[i].MaxFieldID = lastFID
		}
		vals[i] = s.val
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	encodeTbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.mem", NameIdent: qpIdent("public", "mem")})
	enc, err := codec.Encode(encodeTbl, vals)
	if err != nil {
		t.Fatal(err)
	}

	// Evolve struct (dropped field + added absent field) and add an absent HasOriginDefault column.
	readDef := def.Clone()
	readDef.Columns[structPos].Type = structAfter
	origID, err := readDef.AddColumn("c_origin", typestest.Nullable(types.Of(types.String)))
	if err != nil {
		t.Fatal(err)
	}
	origPos, _ := readDef.ColumnIndex(origID)
	readDef.Columns[origPos].HasOriginDefault = true
	readDef.Columns[origPos].OriginDefault = qpOrigin(t, readDef.Columns[origPos], types.StringValue("origin-value"))
	specs = append(specs, struct {
		name string
		typ  types.Type
		val  types.Value
	}{"c_origin", readDef.Columns[origPos].Type, types.StringValue("origin-value")})

	readTbl := codec.Prepare(catalog.TableRef{Def: readDef, Name: "public.mem", NameIdent: qpIdent("public", "mem")})
	st, err := readTbl.DecodeStored(enc.Key(), enc.Value())
	if err != nil {
		t.Fatal(err)
	}
	full, err := st.Row(nil, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	omitted, err := st.Row(nil, codec.None())
	if err != nil {
		t.Fatal(err)
	}
	for i, s := range specs {
		want := account.ValueMemorySize(full.Values()[i])
		got := account.ValueMemorySize(omitted.Values()[i])
		if got != want {
			t.Errorf("column %s: ValueMemorySize(omitted)=%d, want %d", s.name, got, want)
		}
		if i == 0 {
			continue
		}
		if size, isHole := types.HoleMemorySize(omitted.Values()[i]); isHole && size != want {
			t.Errorf("column %s: HoleMemorySize=%d, want %d", s.name, size, want)
		}
	}
}

func TestUpdatePreservesRawFieldsAndDropsResidualAndDeleteOnlyColumns(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE raw_t (id INT64, x INT64, small_unread STRING, old_col STRING, PRIMARY KEY (id))"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO raw_t (id, x, small_unread, old_col) VALUES (1, 10, 'keep-bytes', 'drop-bytes')"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}

	// Add an absent HasOriginDefault column directly on the descriptor so row 1 lacks its field.
	defBefore := mustTable(t, l, "raw_t")
	smallColID := defBefore.Columns[2].ID
	oldColID := defBefore.Columns[3].ID
	defWithOrig := defBefore.Clone()
	origColID, err := defWithOrig.AddColumn("orig", typestest.Nullable(types.Of(types.String)))
	if err != nil {
		t.Fatal(err)
	}
	origPos, _ := defWithOrig.ColumnIndex(origColID)
	defWithOrig.Columns[origPos].HasOriginDefault = true
	defWithOrig.Columns[origPos].OriginDefault = qpOrigin(t, defWithOrig.Columns[origPos], types.StringValue("orig-val"))
	qpCommitRaw(t, l, commitrequest.Request{
		Snapshot:      currentCommittedLSN(t, l),
		Mutations:     []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(defWithOrig.ID), Value: qpMustEncodeDesc(t, defWithOrig)}},
		CatalogChange: opt.Some(commitrequest.CatalogChange{}),
	})

	// Capture small_unread raw bytes before UPDATE.
	k1, v1, ok := qpRawRow(t, l, "raw_t", []types.Value{types.Int64Value(1)})
	if !ok {
		t.Fatal("row 1 missing")
	}
	ct1 := codec.Prepare(catalog.TableRef{Def: mustTable(t, l, "raw_t"), Name: "public.raw_t"})
	wantSmallRaw, ok := rawFieldInRow(t, ct1.Def.ID, v1, smallColID)
	if !ok {
		t.Fatal("missing raw field for small_unread")
	}

	// UPDATE x only: small_unread raw field stays byte-for-byte identical; orig stays absent.
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("UPDATE raw_t SET x = 20 WHERE id = 1"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	_, v2, ok := qpRawRow(t, l, "raw_t", []types.Value{types.Int64Value(1)})
	if !ok {
		t.Fatal("row 1 missing after UPDATE")
	}
	gotSmallRaw, ok := rawFieldInRow(t, ct1.Def.ID, v2, smallColID)
	if !ok || !bytes.Equal(gotSmallRaw, wantSmallRaw) {
		t.Fatalf("small_unread raw bytes changed: got (%x, %v), want %x", gotSmallRaw, ok, wantSmallRaw)
	}
	fids2, err := codec.RowFieldIDs(ct1.Def.ID, v2)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(fids2, origColID) {
		t.Fatalf("absent HasOriginDefault column %d was materialized on UPDATE", origColID)
	}

	// DROP COLUMN old_col: UPDATE of x removes old_col's residual field ID.
	batch(t, l, step("ALTER TABLE raw_t DROP COLUMN old_col"))
	defAfterDrop := mustTable(t, l, "raw_t")
	_, vBeforeDropUpd, ok := qpRawRow(t, l, "raw_t", []types.Value{types.Int64Value(1)})
	if !ok {
		t.Fatal("row 1 missing after DROP COLUMN")
	}
	fidsBeforeDropUpd, err := codec.RowFieldIDs(defAfterDrop.ID, vBeforeDropUpd)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(fidsBeforeDropUpd, oldColID) {
		t.Fatalf("expected residual dropped column %d before UPDATE", oldColID)
	}
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("UPDATE raw_t SET x = 30 WHERE id = 1"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	kAfterDropUpd, vAfterDropUpd, ok := qpRawRow(t, l, "raw_t", []types.Value{types.Int64Value(1)})
	if !ok {
		t.Fatal("row 1 missing after UPDATE following DROP COLUMN")
	}
	fidsAfterDropUpd, err := codec.RowFieldIDs(defAfterDrop.ID, vAfterDropUpd)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(fidsAfterDropUpd, oldColID) {
		t.Fatalf("UPDATE retained dropped column %d: fields=%v", oldColID, fidsAfterDropUpd)
	}

	// StageDeleteOnly column: UPDATE of x omits its field ID.
	defDel := mustTable(t, l, "raw_t").Clone()
	delColID, err := defDel.AddColumn("del_c", typestest.Nullable(types.Of(types.String)))
	if err != nil {
		t.Fatal(err)
	}
	delPos, _ := defDel.ColumnIndex(delColID)
	defDel.Columns[delPos].Stage = catalog.StageDeleteOnly
	defDel.Columns[delPos].HasOriginDefault = true
	defDel.Columns[delPos].Default = &catalog.Expression{SQL: "'d'"}
	defDel.PendingDDL = append(defDel.PendingDDL, catalog.PendingBackfillColumn{
		Header:   catalog.PendingDDLHeader{JobID: qpJobID(t, 77), Stage: catalog.StageDeleteOnly, StopSeq: 1},
		ColumnID: delColID,
	})
	qpCommitRaw(t, l, commitrequest.Request{
		Snapshot:      currentCommittedLSN(t, l),
		Mutations:     []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(defDel.ID), Value: qpMustEncodeDesc(t, defDel)}},
		CatalogChange: opt.Some(commitrequest.CatalogChange{}),
	})
	// Seed raw field bytes for del_c in row 1.
	withDel := slices.Clone(vAfterDropUpd)
	delPayload := []byte("delete-only-residual")
	withDel = binary.AppendUvarint(withDel, uint64(delColID))
	withDel = binary.AppendUvarint(withDel, uint64(len(delPayload)+1))
	withDel = append(withDel, delPayload...)
	qpCommitRaw(t, l, commitrequest.Request{
		Snapshot:  currentCommittedLSN(t, l),
		Writes:    []commitrequest.Range{commitrequest.Point(kAfterDropUpd)},
		Mutations: []logentry.Mutation{logentry.TablePut{Key: kAfterDropUpd, Value: withDel}},
	})
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("UPDATE raw_t SET x = 40 WHERE id = 1"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	_, vAfterDelUpd, ok := qpRawRow(t, l, "raw_t", []types.Value{types.Int64Value(1)})
	if !ok {
		t.Fatal("row 1 missing after UPDATE with StageDeleteOnly column")
	}
	fidsAfterDelUpd, err := codec.RowFieldIDs(defDel.ID, vAfterDelUpd)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(fidsAfterDelUpd, delColID) {
		t.Fatalf("UPDATE retained StageDeleteOnly column %d: fields=%v", delColID, fidsAfterDelUpd)
	}
	_ = k1
}

func rawFieldInRow(t *testing.T, tableID catalog.ObjectID, value []byte, wantID catalog.ColumnID) ([]byte, bool) {
	t.Helper()
	_, rest, err := codec.DecodeRowIDPrefix(tableID, value)
	if err != nil {
		t.Fatal(err)
	}
	for len(rest) > 0 {
		start := rest
		id, n := binary.Uvarint(rest)
		if n <= 0 {
			t.Fatal("bad column id varint")
		}
		rest = rest[n:]
		hdr, hn := binary.Uvarint(rest)
		if hn <= 0 {
			t.Fatal("bad header varint")
		}
		rest = rest[hn:]
		var payloadLen uint64
		if hdr > 0 {
			payloadLen = hdr - 1
		}
		after := rest[payloadLen:]
		if catalog.ColumnID(id) == wantID {
			return start[:len(start)-len(after)], true
		}
		rest = after
	}
	return nil, false
}

type reuseStore struct{ Storage }

func (s reuseStore) View() (View, error) {
	v, err := s.Storage.View()
	if err != nil {
		return nil, err
	}
	return reuseView{v}, nil
}

type reuseView struct{ View }

func reuseScan(fn func(k, v []byte) error) func(k, v []byte) error {
	var kb, vb []byte
	return func(k, v []byte) error {
		kb, vb = append(kb[:0], k...), append(vb[:0], v...)
		return fn(kb, vb)
	}
}

func (v reuseView) Scan(lo, hi []byte, fn func(k, v []byte) error) error {
	return v.View.Scan(lo, hi, reuseScan(fn))
}

func (v reuseView) ScanReverse(lo, hi []byte, fn func(k, v []byte) error) error {
	return v.View.ScanReverse(lo, hi, reuseScan(fn))
}

func (v reuseView) Cursor() (cursor.RangeCursor, error) {
	c, err := v.View.Cursor()
	if err != nil {
		return nil, err
	}
	return reuseCursor{c}, nil
}

type reuseCursor struct{ cursor.RangeCursor }

func (c reuseCursor) Scan(lo, hi []byte, fn func(k, v []byte) error) error {
	return c.RangeCursor.Scan(lo, hi, reuseScan(fn))
}

func (c reuseCursor) ScanReverse(lo, hi []byte, fn func(k, v []byte) error) error {
	return c.RangeCursor.ScanReverse(lo, hi, reuseScan(fn))
}

func TestSortedUpdateWithReusedScanBuffers(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l, step("CREATE TABLE z (id INT64, x INT64, note STRING, PRIMARY KEY (id))"))
	for i := 1; i <= 4; i++ {
		batch(t, l, step(fmt.Sprintf("INSERT INTO z (id, x, note) VALUES (%d, %d, '%s')", i, 10*i, strings.Repeat(string(rune('a'+i)), 8))))
	}
	l.storage = reuseStore{l.storage}
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("UPDATE z SET x = 0 WHERE id > 0 ORDER BY x LIMIT 2")}, nil, nil); err != nil {
		t.Fatalf("update: %v", err)
	}
	var qr queryRows
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT id, x, note FROM z ORDER BY id", nil, &qr); err != nil {
		t.Fatal(err)
	}
	for i, r := range qr.Rows {
		want := strings.Repeat(string(rune('a'+i+1)), 8)
		if r[2].AsString() != want {
			t.Errorf("row %d note=%q want %q", r[0].AsInt64(), r[2].AsString(), want)
		}
	}
}

func TestUpdateStripsDroppedStructField(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE sf (id INT64, x INT64, a Struct(keep STRING, d STRING), PRIMARY KEY (id))"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO sf (id, x, a) VALUES (1, 10, STRUCT('keep-me', 'drop-me'))"),
	}, nil, nil); err != nil {
		t.Fatalf("INSERT sf: %v", err)
	}
	batch(t, l,
		step("ALTER TABLE sf ALTER COLUMN a DROP FIELD d"),
	)
	_, vBefore, ok := qpRawRow(t, l, "sf", []types.Value{types.Int64Value(1)})
	if !ok || !bytes.Contains(vBefore, []byte("drop-me")) {
		t.Fatalf("expected residual dropped field bytes before UPDATE (ok=%v)", ok)
	}
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("UPDATE sf SET x = 20 WHERE id = 1"),
	}, nil, nil); err != nil {
		t.Fatalf("UPDATE sf: %v", err)
	}
	_, vAfter, ok := qpRawRow(t, l, "sf", []types.Value{types.Int64Value(1)})
	if !ok {
		t.Fatal("row 1 missing after UPDATE")
	}
	if bytes.Contains(vAfter, []byte("drop-me")) {
		t.Fatalf("UPDATE retained dropped struct field bytes in %x", vAfter)
	}
	var qr queryRows
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT id, x, a.keep FROM sf WHERE id = 1", nil, &qr); err != nil {
		t.Fatal(err)
	}
	if len(qr.Rows) != 1 || qr.Rows[0][1].AsInt64() != 20 || qr.Rows[0][2].AsString() != "keep-me" {
		t.Fatalf("unexpected row after UPDATE: %v", qr.Rows)
	}
}

func TestNeedStatementShapesWithHolesActive(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	coord := NewJobCoordinator(l)
	batch(t, l,
		step("CREATE TABLE parents (id INT64, label STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE shapes (id INT64, x INT64, y INT64, g INT64 AS (x + 1) STORED, unread STRING, tags Array(STRING), pid Nullable(INT64), PRIMARY KEY (id), CHECK (x >= 0), INDEX (tags), INDEX (pid))"),
	)
	batch(t, l,
		step("INSERT INTO parents (id, label) VALUES (1, 'p1')"),
		step("INSERT INTO shapes (id, x, y, unread, tags, pid) VALUES (1, 10, 5, 'keep-me', ARRAY['a', 'b'], 1)"),
	)

	t.Run("update_check_and_generated", func(t *testing.T) {
		rs, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("UPDATE shapes SET x = 12 WHERE id = 1 RETURNING id, g"),
		}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		wantRows(t, "UPDATE CHECK+GENERATED", rs[0], [][]types.Value{{i64(1), i64(13)}})
	})

	t.Run("upsert_excluded_and_returning", func(t *testing.T) {
		rs, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO shapes (id, x, y, unread, tags, pid) VALUES (1, 20, 7, 'ignored', ARRAY['b', 'c'], 1) ON CONFLICT (id) DO UPDATE SET x = excluded.x RETURNING id, x, g, unread"),
		}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		wantRows(t, "UPSERT EXCLUDED+RETURNING", rs[0], [][]types.Value{{i64(1), i64(20), i64(21), types.StringValue("keep-me")}})
	})

	t.Run("omitted_optional_select_item", func(t *testing.T) {
		var qr queryRows
		if err := l.Query(t.Context(), tenant.Key{}, "SELECT id, x FROM shapes WHERE id = 1 AND OPTIONAL (unread = $u)", nil, &qr); err != nil {
			t.Fatal(err)
		}
		if len(qr.Rows) != 1 || qr.Rows[0][1].AsInt64() != 20 {
			t.Fatalf("omitted OPTIONAL query rows = %v, want [[1 20]]", qr.Rows)
		}
	})

	t.Run("array_index_lookup", func(t *testing.T) {
		var qr queryRows
		if err := l.Query(t.Context(), tenant.Key{}, "SELECT id FROM shapes WHERE has_any(tags, ARRAY['b'])", nil, &qr); err != nil {
			t.Fatal(err)
		}
		if len(qr.Rows) != 1 || qr.Rows[0][0].AsInt64() != 1 {
			t.Fatalf("Array index query rows = %v, want [[1]]", qr.Rows)
		}
	})

	// Backfill and validation stages via online DDL jobs.
	backfillDDLs := []struct {
		name string
		sql  string
	}{
		{"add_column_default", "START JOB ALTER TABLE shapes ADD COLUMN bf_def Nullable(UUID) DEFAULT uuidv7()"},
		{"add_column_generated", "START JOB ALTER TABLE shapes ADD COLUMN bf_gen INT64 AS (x * 2) STORED"},
		{"add_column_autoincrement", "START JOB ALTER TABLE shapes ADD COLUMN bf_seq INT64 AUTO_INCREMENT"},
		{"add_index", "START JOB ALTER TABLE shapes ADD INDEX (y)"},
		{"add_unique", "START JOB ALTER TABLE shapes ADD UNIQUE (y)"},
		{"add_link", "START JOB ALTER TABLE shapes ADD LINK p_lnk (pid) TO parents ENFORCED"},
		{"add_check_validate", "START JOB ALTER TABLE shapes ADD CHECK (x >= 0)"},
		{"set_not_null_validate", "START JOB ALTER TABLE shapes ALTER COLUMN pid SET DATA TYPE INT64"},
	}
	for _, tc := range backfillDDLs {
		t.Run(tc.name, func(t *testing.T) {
			res, _, err := l.StartJob(t.Context(), StartJobRequest{
				SQL: tc.sql,
				Cap: internalcap.MintLoopbackJob(),
			}, nil)
			if err != nil {
				t.Fatalf("%s StartJob: %v", tc.name, err)
			}
			jid, err := ids.ParseJobID(res.JobID)
			if err != nil {
				t.Fatal(err)
			}
			tblID := mustTable(t, l, "shapes").ID
			if _, err := coord.PromoteDDLJob(t.Context(), jid, tblID, catalog.StageDeleteOnly); err != nil {
				t.Fatalf("%s PromoteDDLJob: %v", tc.name, err)
			}
			tasks, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
			if err != nil || len(tasks) != 1 {
				t.Fatalf("%s ListShardPendingDDL = (%d, %v), want 1", tc.name, len(tasks), err)
			}
			job := mustSingleDDLJob(t, coord, jid)
			out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], job.Record.Owner, 1024, false)
			if err != nil {
				t.Fatalf("%s ExecuteDDLChunk: %v", tc.name, err)
			}
			if _, err := coord.FinalizeDDLJob(t.Context(), jid, tblID, out.(ChunkAdvanced).ProcessedRows); err != nil {
				t.Fatalf("%s FinalizeDDLJob: %v", tc.name, err)
			}
		})
	}
}
