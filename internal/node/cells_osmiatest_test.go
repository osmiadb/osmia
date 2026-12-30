//go:build osmiatest

package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func pv(v types.Value) queryprocessor.ParamSlot {
	return queryprocessor.ParamSlot{State: queryprocessor.ParamValue, Value: v}
}

func verifyGlobalView(t *testing.T, n *Node) {
	t.Helper()
	v, err := n.global.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cerr := v.Close(); cerr != nil {
			t.Error(cerr)
		}
	}()
	if _, err := VerifyView(v); err != nil {
		t.Fatalf("VerifyView failed: %v", err)
	}
}

func find4096PK(t *testing.T, n *Node, tableName string, ch byte) string {
	t.Helper()
	v, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	tables, err := catalog.ListObjects[*catalog.Table](v.Scan, v.Get)
	if err != nil {
		t.Fatal(err)
	}
	var def *catalog.Table
	for _, named := range tables {
		if named.Name == tableName {
			def = named.Def
			break
		}
	}
	if def == nil {
		t.Fatalf("table %s not found", tableName)
	}
	pk := strings.Repeat(string(ch), 4079)
	rk, err := codec.BuildRowKey(def, keyspace.NoTenant(), []types.Value{types.StringValue(pk)})
	if err != nil {
		t.Fatal(err)
	}
	if len(rk) != codec.KeyMaxBytes {
		delta := codec.KeyMaxBytes - len(rk)
		pk = strings.Repeat(string(ch), 4079+delta)
		rk, err = codec.BuildRowKey(def, keyspace.NoTenant(), []types.Value{types.StringValue(pk)})
		if err != nil {
			t.Fatal(err)
		}
		if len(rk) != codec.KeyMaxBytes {
			t.Fatalf("computed table_row key len = %d, want %d", len(rk), codec.KeyMaxBytes)
		}
	}
	return pk
}

func mustOpenNodeAt(t *testing.T, fsys vfs.FS) (*Node, *queryprocessor.Processor, *[]int) {
	t.Helper()
	h, _, codes := testHalter()
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	vc := clock.NewVirtual(clock.Real{})
	n, err := Open(withExecutor(t, Options{FS: fsys, Dir: "data", Clock: vc, Stop: h.Stop, Metrics: reg}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	p, err := n.Lead(t.Context())
	if err != nil {
		_ = n.Close(context.Background(), false)
		t.Fatalf("Lead: %v", err)
	}
	return n, p, codes
}

type recordingLog struct {
	journal.Log
	mu      sync.Mutex
	entries [][]byte
}

func (r *recordingLog) Append(ctx context.Context, data []byte) (logentry.Appended, error) {
	app, err := r.Log.Append(ctx, data)
	if err == nil {
		if _, ok := app.(logentry.Accepted); ok {
			r.mu.Lock()
			r.entries = append(r.entries, bytes.Clone(data))
			r.mu.Unlock()
		}
	}
	return app, err
}

func (r *recordingLog) reset() {
	r.mu.Lock()
	r.entries = nil
	r.mu.Unlock()
}

func (r *recordingLog) take() [][]byte {
	r.mu.Lock()
	out := r.entries
	r.entries = nil
	r.mu.Unlock()
	return out
}

// Verification #1: 4,096 B table_row key + 16 KiB BYTES cell (4,100 B row_cell key)
// survives INSERT, small UPDATE, PK change, node restart + Lead, and DELETE.
func TestMaxKey4096RowWithExternalCellSurvivesRestart(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	disk := newLimitedDisk(1 << 40)
	n, p, codes := mustOpenNodeAt(t, disk)
	closed := false
	defer func() {
		if !closed {
			_ = n.Close(context.Background(), false)
		}
	}()
	if err := ddlOn(t.Context(), p, "CREATE TABLE maxk (id STRING, payload BYTES, note INT64, PRIMARY KEY (id)) SHARED"); err != nil {
		t.Fatal(err)
	}
	pk1 := find4096PK(t, n, "maxk", 'a')
	pk2 := find4096PK(t, n, "maxk", 'b')
	big := string(bytes.Repeat([]byte("Z"), 16<<10))

	if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "INSERT INTO maxk (id, payload, note) VALUES ($p1, $p2, 1)", Params: queryprocessor.ParamMap{"p1": pv(types.StringValue(pk1)), "p2": pv(types.BytesValue(big))}},
	}, nil, nil); err != nil {
		t.Fatalf("INSERT 4096B PK + 16KiB cell: %v", err)
	}
	// Confirm a 4,100 B row_cell key exists in the KV store.
	v, err := n.global.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	cellKeyLen := 0
	if err := v.Scan(keys.RowCell.Tag(), keys.RowCell.End(), func(k, _ []byte) error {
		cellKeyLen = len(k)
		return nil
	}); err != nil {
		_ = v.Close()
		t.Fatal(err)
	}
	_ = v.Close()
	if cellKeyLen != codec.KeyMaxBytes+rowvalue.CellColumnIDBytes {
		t.Fatalf("row_cell key length = %d, want %d", cellKeyLen, codec.KeyMaxBytes+rowvalue.CellColumnIDBytes)
	}
	// Small UPDATE and PK replacement across 4,096 B keys.
	if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "UPDATE maxk SET note = 2 WHERE id = $p1", Params: queryprocessor.ParamMap{"p1": pv(types.StringValue(pk1))}},
		{SQL: "DELETE FROM maxk WHERE id = $p1", Params: queryprocessor.ParamMap{"p1": pv(types.StringValue(pk1))}},
		{SQL: "INSERT INTO maxk (id, payload, note) VALUES ($p1, $p2, 2)", Params: queryprocessor.ParamMap{"p1": pv(types.StringValue(pk2)), "p2": pv(types.BytesValue(big))}},
	}, nil, nil); err != nil {
		t.Fatalf("UPDATE + PK replace on 4096B PK: %v", err)
	}
	verifyGlobalView(t, n)

	// Restart node + Lead and verify the 4,100 B row_cell survives and deletes cleanly.
	closed = true
	if err := n.Close(context.Background(), true); err != nil {
		t.Fatalf("Close before restart: %v", err)
	}
	if len(*codes) != 0 {
		t.Fatalf("halt codes before restart: %v", *codes)
	}
	n2, p2, codes2 := mustOpenNodeAt(t, disk)
	defer func() {
		if err := n2.Close(context.Background(), true); err != nil {
			t.Errorf("Close after restart: %v", err)
		}
		if len(*codes2) != 0 {
			t.Errorf("halt codes after restart: %v", *codes2)
		}
	}()
	verifyGlobalView(t, n2)
	res, err := p2.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "SELECT note, byte_length(payload) FROM maxk WHERE id = $p1", Params: queryprocessor.ParamMap{"p1": pv(types.StringValue(pk2))}},
	}, nil, nil)
	if err != nil || len(res) != 1 || len(res[0].Rows) != 1 || res[0].Rows[0][0].AsInt64() != 2 || res[0].Rows[0][1].AsInt64() != 16<<10 {
		t.Fatalf("SELECT after restart = (%+v, %v)", res, err)
	}
	if _, err := p2.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "DELETE FROM maxk WHERE id = $p1", Params: queryprocessor.ParamMap{"p1": pv(types.StringValue(pk2))}},
	}, nil, nil); err != nil {
		t.Fatalf("DELETE after restart: %v", err)
	}
	verifyGlobalView(t, n2)
}

// VerifyView detects orphan, missing, wrong-length, wrong-SHA-256, and wrong-prefix cells.
func TestVerifyViewDetectsRowCellMismatches(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	c := openColNodeWith(t, nil, 64)
	c.ddl("CREATE TABLE vc (id INT64, s Nullable(STRING), PRIMARY KEY (id))")
	big := strings.Repeat("v", 20<<10)
	if _, err := c.p.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "INSERT INTO vc (id, s) VALUES (1, $p1)", Params: queryprocessor.ParamMap{"p1": pv(types.StringValue(big))}},
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	verifyGlobalView(t, c.n)

	v, err := c.n.global.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	var rowKey, rowVal, ck, cv []byte
	if err := v.Scan(keys.TableRow.Tag(), keys.TableRow.End(), func(k, val []byte) error {
		rowKey, rowVal = bytes.Clone(k), bytes.Clone(val)
		return nil
	}); err != nil {
		_ = v.Close()
		t.Fatal(err)
	}
	if err := v.Scan(keys.RowCell.Tag(), keys.RowCell.End(), func(k, val []byte) error {
		ck, cv = bytes.Clone(k), bytes.Clone(val)
		return nil
	}); err != nil {
		_ = v.Close()
		t.Fatal(err)
	}
	_ = v.Close()
	if len(ck) == 0 || len(rowKey) == 0 {
		t.Fatal("expected table_row and row_cell entries")
	}

	applyMut := func(mut logentry.Mutation) {
		t.Helper()
		lsn := c.n.global.machine.AppliedLSN() + 1
		body, err := logentry.EncodeEntry(logentry.Entry{
			LSN:        lsn,
			LeaderTime: ids.StampOf(c.vc.WallNow().Time().UTC().Add(time.Duration(lsn) * time.Second)),
			Mutations:  []logentry.Mutation{mut},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := c.n.global.machine.Apply(lsn, body); err != nil {
			t.Fatal(err)
		}
	}
	expectCorrupt := func(name string) {
		t.Helper()
		vw, err := c.n.global.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = vw.Close() }()
		if _, err := VerifyView(vw); !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Fatalf("%s: VerifyView err = %v, want ErrDataCorrupted", name, err)
		}
	}

	// 1. Corrupt bytes (wrong SHA-256).
	badHash := bytes.Clone(cv)
	badHash[len(badHash)-1] ^= 0xff
	applyMut(logentry.TablePut{Key: ck, Value: badHash})
	expectCorrupt("wrong_sha256")

	// 2. Corrupt StringPrefix inside the table_row mark while keeping the cell
	// bytes valid (so SHA-256 matches and prefix verification itself catches it).
	applyMut(logentry.TablePut{Key: ck, Value: cv})
	rid, _, err := rowvalue.DecodeRowIDPrefix(rowVal)
	if err != nil {
		t.Fatal(err)
	}
	var badMarkRow []byte
	if rid != 0 {
		badMarkRow = rowvalue.AppendRowIDPrefix(nil, rid)
	}
	if err := rowvalue.WalkMarks(rowVal, func(colID uint32, m rowvalue.Mark) error {
		m.StringPrefix[5] ^= 0xff
		badMarkRow = rowvalue.EncodeMarkField(badMarkRow, colID, m)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	applyMut(logentry.TablePut{Key: rowKey, Value: badMarkRow})
	vwPfx, err := c.n.global.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyView(vwPfx); !errors.Is(err, diskerr.ErrDataCorrupted) || !strings.Contains(err.Error(), "prefix") {
		_ = vwPfx.Close()
		t.Fatalf("wrong_prefix: VerifyView err = %v, want ErrDataCorrupted mentioning prefix", err)
	}
	_ = vwPfx.Close()
	applyMut(logentry.TablePut{Key: rowKey, Value: rowVal})

	// 3. Wrong length.
	applyMut(logentry.TablePut{Key: ck, Value: cv[:len(cv)-1]})
	expectCorrupt("wrong_length")

	// 4. Missing cell.
	applyMut(logentry.TableDelete{Key: ck})
	expectCorrupt("missing_cell")

	// 5. Restore valid cell, then add orphan cell for a non-existent row.
	applyMut(logentry.TablePut{Key: ck, Value: cv})
	verifyGlobalView(t, c.n)
	orphan := bytes.Clone(ck)
	orphan[len(orphan)-1] = 99
	applyMut(logentry.TablePut{Key: orphan, Value: cv})
	expectCorrupt("orphan_cell")
}

// Verification #3: sealed-table index UPDATE/DELETE with >= 16 KiB BYTES column
// (a) public and unread, (b) after DROP COLUMN, (c) WRITE_ONLY online ADD COLUMN.
func TestSealedTableIndexWriteWithExternalCells(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	c := openColNodeWith(t, nil, 16)
	c.ddl("CREATE TABLE sealed_c (id INT64, k INT64, big Nullable(BYTES), PRIMARY KEY (id), INDEX (k))")
	big := string(bytes.Repeat([]byte("c"), 16<<10))
	for i := int64(1); i <= 24; i++ {
		if _, err := c.p.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: "INSERT INTO sealed_c (id, k, big) VALUES ($p1, $p2, $p3)", Params: queryprocessor.ParamMap{
				"p1": pv(types.Int64Value(i)),
				"p2": pv(types.Int64Value(i % 6)),
				"p3": pv(types.BytesValue(big)),
			}},
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	c.run()
	verifyGlobalView(t, c.n)

	// (a) public and unread.
	c.exec(tenant.Key{},
		"UPDATE sealed_c SET k = 101 WHERE k = 1",
		"DELETE FROM sealed_c WHERE k = 2",
	)
	verifyGlobalView(t, c.n)

	// (b) after DROP COLUMN big.
	c.ddl("ALTER TABLE sealed_c DROP COLUMN big")
	c.exec(tenant.Key{},
		"UPDATE sealed_c SET k = 203 WHERE k = 3",
		"DELETE FROM sealed_c WHERE k = 4",
	)
	verifyGlobalView(t, c.n)

	// (c) WRITE_ONLY stage of online ADD COLUMN with a large DEFAULT.
	bigDef := strings.Repeat("d", 16<<10)
	if _, _, err := c.p.StartJob(t.Context(), queryprocessor.StartJobRequest{
		SQL: "START JOB ALTER TABLE sealed_c ADD COLUMN big_def Nullable(STRING) DEFAULT CAST(uuidv7() AS STRING) || '" + bigDef + "'",
		Cap: internalcap.MintLoopbackJob(),
	}, nil); err != nil {
		t.Fatal(err)
	}
	c.exec(tenant.Key{},
		"UPDATE sealed_c SET k = 305 WHERE k = 5",
		"DELETE FROM sealed_c WHERE k = 0",
	)
	verifyGlobalView(t, c.n)
}

// Verification #7: SharedDataDelta, refkv Root.Bytes (apply and Rebuild), and
// system.table_stats.size_bytes match with split on and off.
func TestCountedSizesMatchWithSplitOnAndOff(t *testing.T) {
	run := func(split bool) (sizeBytesShared, sizeBytesTenant uint64, refAfterApply, refAfterRebuild int64) {
		var restore func()
		if split {
			restore = codec.SetCellSplitForTest(int(codec.CellMinimum))
		} else {
			restore = codec.SetCellSplitForTest(0)
		}
		defer restore()

		c := openColNodeWith(t, nil, 64)
		c.ddl(
			"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
			"CREATE TABLE sh_sz (id INT64, big Nullable(BYTES), PRIMARY KEY (id)) SHARED",
			"CREATE TABLE tn_sz (tn tk_string, id INT64, big Nullable(BYTES), PRIMARY KEY (id)) TENANT KEY (tn)",
		)
		big1 := string(bytes.Repeat([]byte("a"), 20<<10))
		big2 := string(bytes.Repeat([]byte("b"), 24<<10))
		tns, _ := c.tenants(1, true)
		for _, target := range []struct {
			tn  tenant.Key
			tbl string
		}{
			{tenant.Key{}, "sh_sz"},
			{tns[0], "tn_sz"},
		} {
			for i := int64(1); i <= 4; i++ {
				if _, err := c.p.ExecuteTx(t.Context(), target.tn, []queryprocessor.Step{
					{SQL: "INSERT INTO " + target.tbl + " (id, big) VALUES ($p1, $p2)", Params: queryprocessor.ParamMap{
						"p1": pv(types.Int64Value(i)),
						"p2": pv(types.BytesValue(big1)),
					}},
				}, nil, nil); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := c.p.ExecuteTx(t.Context(), target.tn, []queryprocessor.Step{
				{SQL: "UPDATE " + target.tbl + " SET big = $p1 WHERE id = 1", Params: queryprocessor.ParamMap{"p1": pv(types.BytesValue(big2))}},
				{SQL: "DELETE FROM " + target.tbl + " WHERE id = 2"},
				{SQL: "DELETE FROM " + target.tbl + " WHERE id >= 3 AND id <= 3"},
			}, nil, nil); err != nil {
				t.Fatal(err)
			}
		}
		refAfterApply = c.n.ref.Root().Bytes
		v, err := c.n.global.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		if err := c.n.ref.Rebuild(v, false); err != nil {
			_ = v.Close()
			t.Fatal(err)
		}
		_ = v.Close()
		refAfterRebuild = c.n.ref.Root().Bytes
		var rows collectRows
		if err := c.p.Query(t.Context(), tenant.Key{}, "SELECT table_name, size_bytes FROM system.table_stats WHERE table_name IN ('sh_sz', 'tn_sz')", nil, &rows); err != nil {
			t.Fatal(err)
		}
		for _, r := range rows.rows {
			switch r[0].AsString() {
			case "sh_sz":
				sizeBytesShared = r[1].AsUint64()
			case "tn_sz":
				sizeBytesTenant = r[1].AsUint64()
			}
		}
		return
	}

	shOff, tnOff, refApplyOff, refRebuildOff := run(false)
	shOn, tnOn, refApplyOn, refRebuildOn := run(true)
	if shOn != shOff || tnOn != tnOff {
		t.Fatalf("size_bytes mismatch: split=(sh:%d tn:%d) inline=(sh:%d tn:%d)", shOn, tnOn, shOff, tnOff)
	}
	if refApplyOn != refApplyOff || refRebuildOn != refRebuildOff {
		t.Fatalf("refkv Root.Bytes mismatch: split=(apply:%d rebuild:%d) inline=(apply:%d rebuild:%d)", refApplyOn, refRebuildOn, refApplyOff, refRebuildOff)
	}
}

// Verification #8: split at 512 B on a SHARED table with no INDEX, 4,096 B row
// key and 999 BYTES columns of 600 B each. Each delete counts 4,099,996 B,
// 16 rows match the entry mutation bytes exactly, and the 17th fails with
// TX_TOO_LARGE (limit=writes).
func TestCountedWriteSizeBoundsCommitEntryForCellDeletes(t *testing.T) {
	restore := codec.SetCellSplitForTest(512)
	defer restore()

	journals := map[ids.ShardID]journal.Log{}
	var globalRec *recordingLog
	for _, id := range AllShardIDs() {
		lg := mem.New()
		if id == shardmap.GlobalID {
			globalRec = &recordingLog{Log: lg}
			journals[id] = globalRec
		} else {
			journals[id] = lg
		}
	}
	h, _, codes := testHalter()
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	n, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.NewVirtual(clock.Real{}), Stop: h.Stop, Metrics: reg, Journals: journals}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cerr := n.Close(context.Background(), false); cerr != nil {
			t.Errorf("Close: %v", cerr)
		}
		if len(*codes) != 0 {
			t.Errorf("halt codes: %v", *codes)
		}
	}()
	p, err := n.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	var cols []string
	cols = append(cols, "id STRING")
	var colNames []string
	for i := 1; i <= 999; i++ {
		name := fmt.Sprintf("c%d", i)
		cols = append(cols, name+" BYTES")
		colNames = append(colNames, name)
	}
	cols = append(cols, "PRIMARY KEY (id)")
	if err := ddlOn(t.Context(), p, "CREATE TABLE wide999 ("+strings.Join(cols, ", ")+") SHARED"); err != nil {
		t.Fatal(err)
	}

	val600 := string(bytes.Repeat([]byte("q"), 600))
	params := make(queryprocessor.ParamMap, 1000)
	placeholders := make([]string, 1000)
	placeholders[0] = "$p1"
	for i := 1; i <= 999; i++ {
		pn := fmt.Sprintf("p%d", i+1)
		params[pn] = pv(types.BytesValue(val600))
		placeholders[i] = "$" + pn
	}
	insertSQL := "INSERT INTO wide999 (id, " + strings.Join(colNames, ", ") + ") VALUES (" + strings.Join(placeholders, ", ") + ")"
	pks := make([]string, 17)
	for i := range pks {
		pks[i] = find4096PK(t, n, "wide999", byte('a'+i))
		params["p1"] = pv(types.StringValue(pks[i]))
		if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: insertSQL, Params: params}}, nil, nil); err != nil {
			t.Fatalf("insert row %d: %v", i, err)
		}
	}

	const wantPerRow = int64(4096 + 999*(4096+4))
	if wantPerRow != 4_099_996 {
		t.Fatalf("wantPerRow = %d, expected 4099996", wantPerRow)
	}
	if 16*wantPerRow > account.WritesMax || 17*wantPerRow <= account.WritesMax {
		t.Fatalf("expected 16 rows <= WritesMax (%d) < 17 rows", account.WritesMax)
	}

	// 17-row delete must fail with TX_TOO_LARGE (limit=writes).
	steps17 := make([]queryprocessor.Step, 17)
	for i := range 17 {
		steps17[i] = queryprocessor.Step{
			SQL:    "DELETE FROM wide999 WHERE id = $p1",
			Params: queryprocessor.ParamMap{"p1": pv(types.StringValue(pks[i]))},
		}
	}
	_, err = p.ExecuteTx(t.Context(), tenant.Key{}, steps17, nil, nil)
	dbe, ok := errors.AsType[*dberr.Error](err)
	if !ok || dbe.Reason() != reasons.TxTooLarge {
		t.Fatalf("17-row delete err = %v, want TX_TOO_LARGE", err)
	}
	if lim, ok := dbe.Value(reasons.MetadataLimit); !ok || lim != "writes" {
		t.Fatalf("17-row delete metadata limit = (%q, %v), want writes", lim, ok)
	}

	// 16-row delete must commit and its log entry mutation bytes must equal
	// 16 * 4,099,996 exactly.
	globalRec.reset()
	if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, steps17[:16], nil, nil); err != nil {
		t.Fatalf("16-row delete failed: %v", err)
	}
	var entryBytes int64
	for i, raw := range globalRec.take() {
		e, err := logentry.DecodeEntry(logentry.LSN(i+1), raw)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range e.Mutations {
			switch x := m.(type) {
			case logentry.TablePut:
				entryBytes += int64(len(x.Key) + len(x.Value))
			case logentry.TableDelete:
				entryBytes += int64(len(x.Key))
			}
		}
	}
	if entryBytes != 16*wantPerRow {
		t.Fatalf("16-row delete entry mutation bytes = %d, want exactly %d", entryBytes, 16*wantPerRow)
	}
	verifyGlobalView(t, n)
}

func verifyShardView(t *testing.T, sh *shardUnit) {
	t.Helper()
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cerr := v.Close(); cerr != nil {
			t.Error(cerr)
		}
	}()
	if _, err := VerifyView(v); err != nil {
		t.Fatalf("VerifyView(%s) failed: %v", sh.id, err)
	}
}

func mustTableIDOnMeta(t *testing.T, n *Node, tableName string) ids.ObjectID {
	t.Helper()
	mv, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mv.Close() }()
	target, found, err := catalog.Get(mv.Get).Name(catalog.PublicID, tableName)
	if err != nil || !found {
		t.Fatalf("resolve public.%s: found=%v err=%v", tableName, found, err)
	}
	return target.ID
}

func dumpSecondaryOnShard(t *testing.T, n *Node, sh *shardUnit, tableName string) map[string][]byte {
	t.Helper()
	tid := mustTableIDOnMeta(t, n, tableName)
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	out := map[string][]byte{}
	for _, span := range catalog.SecondaryRowSpans(tid) {
		if k, ok := keys.KindOf(span.Start); ok && k == keys.RowCell {
			continue
		}
		if err := v.Scan(span.Start, span.End, func(k, val []byte) error {
			out[string(k)] = bytes.Clone(val)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// Verification #4: real multi-shard BuildAgain streams one row at a time across
// 16 rows holding 1 MiB cells while an ADD CONSTRAINT CHECK commits on Meta and
// syncs to the Data Shard via catsync.
func TestBuildAgainStreamingPeakMemory(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	c := openColNodeWith(t, nil, 64)
	c.ddl(
		"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE strm (tn tk_string, id INT64, note INT64, big BYTES, PRIMARY KEY (id)) TENANT KEY (tn)",
		"CREATE TABLE strm_v (tn tk_string, id INT64, note INT64, big BYTES, PRIMARY KEY (id)) TENANT KEY (tn)",
	)
	tns, shards := c.tenants(1, true)
	tn, sh := tns[0], shards[0]
	big1M := string(bytes.Repeat([]byte("m"), 1<<20))
	for i := int64(1); i <= 16; i++ {
		if _, err := c.p.ExecuteTx(t.Context(), tn, []queryprocessor.Step{
			{SQL: "INSERT INTO strm (id, note, big) VALUES ($p1, 1, $p2)", Params: queryprocessor.ParamMap{
				"p1": pv(types.Int64Value(i)),
				"p2": pv(types.BytesValue(big1M)),
			}},
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}

	rowwrite.ResetRebuildStatsForTest()
	if err := c.p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "UPDATE strm SET note = 2"}); err != nil {
			return queryprocessor.Rollback, err
		}
		_, meta, jerr := c.p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB ALTER TABLE strm ADD CONSTRAINT ck_big CHECK (byte_length(big) >= 1048576)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if jerr != nil {
			return queryprocessor.Rollback, jerr
		}
		if err := c.n.syncer.SyncShardsTo(t.Context(), meta.CatalogVersion, sh.id); err != nil {
			return queryprocessor.Rollback, err
		}
		return queryprocessor.Commit, nil
	}); err != nil {
		t.Fatalf("streaming BuildAgain tx failed: %v", err)
	}
	calls, peak := rowwrite.RebuildStatsForTest()
	if calls < 1 {
		t.Fatalf("BuildAgain call count = %d, want >= 1", calls)
	}
	if peak == 0 || peak > 2<<20 {
		t.Fatalf("BuildAgain peak simultaneously held cell bytes = %d, want 1 row (~1 MiB, <= 2 MiB)", peak)
	}
	verifyShardView(t, sh)

	// Violating row fails with CHECK_VIOLATION inside BuildAgain.
	bigSmall := string(bytes.Repeat([]byte("s"), 1<<20-10))
	for i := int64(1); i <= 4; i++ {
		p := big1M
		if i == 3 {
			p = bigSmall
		}
		if _, err := c.p.ExecuteTx(t.Context(), tn, []queryprocessor.Step{
			{SQL: "INSERT INTO strm_v (id, note, big) VALUES ($p1, 1, $p2)", Params: queryprocessor.ParamMap{
				"p1": pv(types.Int64Value(i)),
				"p2": pv(types.BytesValue(p)),
			}},
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	rowwrite.ResetRebuildStatsForTest()
	verr := c.p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "UPDATE strm_v SET note = 2"}); err != nil {
			return queryprocessor.Rollback, err
		}
		_, meta, jerr := c.p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB ALTER TABLE strm_v ADD CONSTRAINT ck_v CHECK (byte_length(big) >= 1048576)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if jerr != nil {
			return queryprocessor.Rollback, jerr
		}
		if err := c.n.syncer.SyncShardsTo(t.Context(), meta.CatalogVersion, sh.id); err != nil {
			return queryprocessor.Rollback, err
		}
		return queryprocessor.Commit, nil
	})
	dbe, ok := errors.AsType[*dberr.Error](verr)
	if !ok || dbe.Reason() != reasons.CheckViolation {
		t.Fatalf("violating BuildAgain tx err = %v, want CHECK_VIOLATION", verr)
	}
}

// Verification #5a/b: concurrent ADD COLUMN backfill with large DEFAULT +
// older-snapshot user DELETE and PK replacement go through BuildAgain and pass VerifyView.
func TestBuildAgainWithConcurrentLargeDefaultBackfill(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	c := openColNodeWith(t, nil, 64)
	c.ddl(
		"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE bf_del (tn tk_string, id INT64, note INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		"CREATE TABLE bf_pk (tn tk_string, id INT64, note INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
	)
	tns, shards := c.tenants(1, true)
	tn, sh := tns[0], shards[0]
	for _, tbl := range []string{"bf_del", "bf_pk"} {
		for i := int64(1); i <= 2; i++ {
			c.exec(tn, fmt.Sprintf("INSERT INTO %s (id, note) VALUES (%d, 1)", tbl, i))
		}
	}
	coord := queryprocessor.NewJobCoordinator(c.n.meta.proc)
	bigDef := strings.Repeat("d", 20<<10)

	// (a) Concurrent ADD COLUMN backfill + older-snapshot user DELETE.
	rowwrite.ResetRebuildStatsForTest()
	if err := c.p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "DELETE FROM bf_del WHERE id = 1"}); err != nil {
			return queryprocessor.Rollback, err
		}
		res, meta, err := c.p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB ALTER TABLE bf_del ADD COLUMN big_def Nullable(STRING) DEFAULT CAST(uuidv7() AS STRING) || '" + bigDef + "'",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			return queryprocessor.Rollback, err
		}
		jid, _ := ids.ParseJobID(res.JobID)
		tid := mustTableIDOnMeta(t, c.n, "bf_del")
		promoted, err := coord.PromoteDDLJob(t.Context(), jid, tid, catalog.StageDeleteOnly)
		if err != nil {
			return queryprocessor.Rollback, err
		}
		if err := c.n.syncer.SyncShardsTo(t.Context(), max(meta.CatalogVersion, promoted.CatalogVersion), sh.id); err != nil {
			return queryprocessor.Rollback, err
		}
		tasks, err := coord.ListShardPendingDDL(t.Context(), sh.id)
		if err != nil {
			return queryprocessor.Rollback, err
		}
		jobs, err := coord.ListActiveMetaDDLJobs(t.Context())
		if err != nil {
			return queryprocessor.Rollback, err
		}
		var owner jobfmt.JobOwner
		for _, j := range jobs {
			if j.Record.ID == jid {
				owner = j.Record.Owner
			}
		}
		for _, task := range tasks {
			if task.JobID == jid {
				if _, err := coord.ExecuteDDLChunk(t.Context(), sh.id, task, owner, 1024, false); err != nil {
					return queryprocessor.Rollback, err
				}
			}
		}
		return queryprocessor.Commit, nil
	}); err != nil {
		t.Fatalf("concurrent ADD COLUMN backfill + DELETE tx: %v", err)
	}
	if calls, _ := rowwrite.RebuildStatsForTest(); calls < 1 {
		t.Fatalf("expected BuildAgain on concurrent backfill + DELETE, got calls=%d", calls)
	}
	verifyShardView(t, sh)

	// (b) Concurrent ADD COLUMN backfill + older-snapshot user DELETE+INSERT (new PK).
	rowwrite.ResetRebuildStatsForTest()
	if err := c.p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "DELETE FROM bf_pk WHERE id = 1"}); err != nil {
			return queryprocessor.Rollback, err
		}
		if _, err := it.Execute(queryprocessor.Step{SQL: "INSERT INTO bf_pk (id, note) VALUES (10, 2)"}); err != nil {
			return queryprocessor.Rollback, err
		}
		res, meta, err := c.p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB ALTER TABLE bf_pk ADD COLUMN big_def Nullable(STRING) DEFAULT CAST(uuidv7() AS STRING) || '" + bigDef + "'",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			return queryprocessor.Rollback, err
		}
		jid, _ := ids.ParseJobID(res.JobID)
		tid := mustTableIDOnMeta(t, c.n, "bf_pk")
		promoted, err := coord.PromoteDDLJob(t.Context(), jid, tid, catalog.StageDeleteOnly)
		if err != nil {
			return queryprocessor.Rollback, err
		}
		if err := c.n.syncer.SyncShardsTo(t.Context(), max(meta.CatalogVersion, promoted.CatalogVersion), sh.id); err != nil {
			return queryprocessor.Rollback, err
		}
		tasks, err := coord.ListShardPendingDDL(t.Context(), sh.id)
		if err != nil {
			return queryprocessor.Rollback, err
		}
		jobs, err := coord.ListActiveMetaDDLJobs(t.Context())
		if err != nil {
			return queryprocessor.Rollback, err
		}
		var owner jobfmt.JobOwner
		for _, j := range jobs {
			if j.Record.ID == jid {
				owner = j.Record.Owner
			}
		}
		for _, task := range tasks {
			if task.JobID == jid {
				if _, err := coord.ExecuteDDLChunk(t.Context(), sh.id, task, owner, 1024, false); err != nil {
					return queryprocessor.Rollback, err
				}
			}
		}
		return queryprocessor.Commit, nil
	}); err != nil {
		t.Fatalf("concurrent ADD COLUMN backfill + PK replace tx: %v", err)
	}
	if calls, _ := rowwrite.RebuildStatsForTest(); calls < 1 {
		t.Fatalf("expected BuildAgain on concurrent backfill + PK replace, got calls=%d", calls)
	}
	verifyShardView(t, sh)
}

// Verification #6: BuildAgain with existing INDEX, UNIQUE, and Array INDEX (>= 16 KiB)
// produces exact same index, unique, and row ID map entries as a fresh write.
func TestBuildAgainWithExistingIndexesAndExternalCells(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	buildArray := func(tag string, count int) types.Value {
		elems := make([]types.Value, count)
		for i := range elems {
			elems[i] = types.StringValue(fmt.Sprintf("%s-%04d-%s", tag, i, strings.Repeat("a", 16)))
		}
		return types.ArrayValue(elems)
	}
	arr1 := buildArray("one", 900)
	arr2 := buildArray("two", 900)

	cRebuilt := openColNodeWith(t, nil, 64)
	cRebuilt.ddl(
		"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE ix_t (tn tk_string, id INT64, k INT64, u INT64, arr Array(STRING), PRIMARY KEY (id), UNIQUE (u), INDEX (k), INDEX (arr)) TENANT KEY (tn)",
	)
	tnsR, shardsR := cRebuilt.tenants(1, true)
	tnR, shR := tnsR[0], shardsR[0]
	rowwrite.ResetRebuildStatsForTest()
	if err := cRebuilt.p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tnR, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "INSERT INTO ix_t (id, k, u, arr) VALUES (1, 10, 100, $p1)", Params: queryprocessor.ParamMap{"p1": pv(arr1)}}); err != nil {
			return queryprocessor.Rollback, err
		}
		if _, err := it.Execute(queryprocessor.Step{SQL: "INSERT INTO ix_t (id, k, u, arr) VALUES (2, 20, 200, $p1)", Params: queryprocessor.ParamMap{"p1": pv(arr2)}}); err != nil {
			return queryprocessor.Rollback, err
		}
		_, meta, err := cRebuilt.p.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{{SQL: "ALTER TABLE ix_t ADD COLUMN extra Nullable(INT64) DEFAULT 7"}}, nil, nil)
		if err != nil {
			return queryprocessor.Rollback, err
		}
		if err := cRebuilt.n.syncer.SyncShardsTo(t.Context(), meta.CatalogVersion, shR.id); err != nil {
			return queryprocessor.Rollback, err
		}
		return queryprocessor.Commit, nil
	}); err != nil {
		t.Fatalf("BuildAgain tx failed: %v", err)
	}
	if calls, _ := rowwrite.RebuildStatsForTest(); calls < 1 {
		t.Fatalf("expected BuildAgain to run, got calls=%d", calls)
	}
	verifyShardView(t, shR)

	cFresh := openColNodeWith(t, nil, 64)
	cFresh.ddl(
		"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE ix_t (tn tk_string, id INT64, k INT64, u INT64, arr Array(STRING), PRIMARY KEY (id), UNIQUE (u), INDEX (k), INDEX (arr)) TENANT KEY (tn)",
		"ALTER TABLE ix_t ADD COLUMN extra Nullable(INT64) DEFAULT 7",
	)
	tnsF, shardsF := cFresh.tenants(1, true)
	tnF, shF := tnsF[0], shardsF[0]
	if _, err := cFresh.p.ExecuteTx(t.Context(), tnF, []queryprocessor.Step{
		{SQL: "INSERT INTO ix_t (id, k, u, arr) VALUES (1, 10, 100, $p1)", Params: queryprocessor.ParamMap{"p1": pv(arr1)}},
		{SQL: "INSERT INTO ix_t (id, k, u, arr) VALUES (2, 20, 200, $p1)", Params: queryprocessor.ParamMap{"p1": pv(arr2)}},
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	verifyShardView(t, shF)

	got := dumpSecondaryOnShard(t, cRebuilt.n, shR, "ix_t")
	want := dumpSecondaryOnShard(t, cFresh.n, shF, "ix_t")
	if len(got) != len(want) || len(got) == 0 {
		t.Fatalf("secondary entry count rebuilt=%d fresh=%d", len(got), len(want))
	}
	for k, wv := range want {
		gv, ok := got[k]
		if !ok || !bytes.Equal(gv, wv) {
			t.Fatalf("secondary entry %x differs: ok=%v got=%x want=%x", []byte(k), ok, gv, wv)
		}
	}
}

// End-to-end sealed .cpart test for external STRING 64-byte mark prefix ZoneMap
// upper bound: exact equality and range predicates must match KV results.
func TestSealedTableExternalStringZoneMapBound(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	c := openColNodeWith(t, nil, 16)
	c.ddl(
		"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE str_zm (tn tk_string, id INT64, s STRING, PRIMARY KEY (id)) TENANT KEY (tn)",
	)
	tns, shards := c.tenants(1, true)
	tn, sh := tns[0], shards[0]
	prefix64 := strings.Repeat("a", 64)
	exact := prefix64 + strings.Repeat("z", int(codec.CellMinimum))
	for i := int64(1); i <= 20; i++ {
		if _, err := c.p.ExecuteTx(t.Context(), tn, []queryprocessor.Step{
			{SQL: "INSERT INTO str_zm (id, s) VALUES ($p1, $p2)", Params: queryprocessor.ParamMap{
				"p1": pv(types.Int64Value(i)),
				"p2": pv(types.StringValue(exact)),
			}},
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	c.run()
	if len(parts(sh)) == 0 {
		t.Fatal("expected sealed .cpart file for str_zm")
	}
	for _, tc := range []struct {
		name  string
		sql   string
		param string
	}{
		{"eq", "SELECT id FROM str_zm WHERE s = $p1", exact},
		{"gt_prefix64", "SELECT id FROM str_zm WHERE s > $p1", prefix64},
		{"ge_exact", "SELECT id FROM str_zm WHERE s >= $p1", exact},
	} {
		var rows collectRows
		if err := c.p.Query(t.Context(), tn, tc.sql, queryprocessor.ParamMap{"p1": pv(types.StringValue(tc.param))}, &rows); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if len(rows.rows) != 20 {
			t.Fatalf("%s: got %d rows from sealed .cpart table, want 20 (ZoneMap pruned valid oversized STRING)", tc.name, len(rows.rows))
		}
	}
	verifyShardView(t, sh)
}

// BuildAgain with writer OFF must preserve UNIQUE entries across same-key
// DELETE+INSERT, DELETE+move-onto-deleted-PK, and PK+UNIQUE swap.
func TestBuildAgainDeleteInsertSamePKPreservesUnique_WriterOff(t *testing.T) {
	runCase := func(name string, seed, stmts []string, dupSQL string, wantUnique int) {
		t.Run(name, func(t *testing.T) {
			c := openColNodeWith(t, nil, 64)
			c.ddl(
				"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
				"CREATE TABLE au (tn tk_string, id INT64, u INT64, k INT64, PRIMARY KEY (id), UNIQUE (u), INDEX (k)) TENANT KEY (tn)",
			)
			tns, shards := c.tenants(1, true)
			tn, sh := tns[0], shards[0]
			c.exec(tn, seed...)
			rowwrite.ResetRebuildStatsForTest()
			if err := c.p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
				for _, s := range stmts {
					if _, err := it.Execute(queryprocessor.Step{SQL: s}); err != nil {
						return queryprocessor.Rollback, err
					}
				}
				_, meta, err := c.p.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{{SQL: "ALTER TABLE au ADD COLUMN extra Nullable(INT64) DEFAULT 7"}}, nil, nil)
				if err != nil {
					return queryprocessor.Rollback, err
				}
				return queryprocessor.Commit, c.n.syncer.SyncShardsTo(t.Context(), meta.CatalogVersion, sh.id)
			}); err != nil {
				t.Fatalf("tx: %v", err)
			}
			if calls, _ := rowwrite.RebuildStatsForTest(); calls < 1 {
				t.Fatalf("expected BuildAgain to run, got calls=%d", calls)
			}
			v, err := sh.machine.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			tid := mustTableIDOnMeta(t, c.n, "au")
			uqCount := 0
			for _, span := range catalog.SecondaryRowSpans(tid) {
				if kd, ok := keys.KindOf(span.Start); ok && kd == keys.UniqueEntry {
					if err := v.Scan(span.Start, span.End, func([]byte, []byte) error { uqCount++; return nil }); err != nil {
						_ = v.Close()
						t.Fatal(err)
					}
				}
			}
			_ = v.Close()
			if uqCount != wantUnique {
				t.Fatalf("unique entry count = %d, want %d", uqCount, wantUnique)
			}
			_, err = c.p.ExecuteTx(t.Context(), tn, []queryprocessor.Step{{SQL: dupSQL}}, nil, nil)
			if dbe, ok := errors.AsType[*dberr.Error](err); !ok || dbe.Reason() != reasons.UniqueViolation {
				t.Fatalf("duplicate insert err = %v, want UNIQUE_VIOLATION", err)
			}
		})
	}
	runCase("delete_insert_same_pk",
		[]string{"INSERT INTO au (id, u, k) VALUES (1, 100, 5)"},
		[]string{"DELETE FROM au WHERE id = 1", "INSERT INTO au (id, u, k) VALUES (1, 100, 6)"},
		"INSERT INTO au (id, u, k) VALUES (2, 100, 7)",
		1,
	)
	runCase("delete_insert_swap_pk_and_unique",
		[]string{"INSERT INTO au (id, u, k) VALUES (1, 100, 5), (2, 200, 6)"},
		[]string{
			"DELETE FROM au WHERE id = 1",
			"DELETE FROM au WHERE id = 2",
			"INSERT INTO au (id, u, k) VALUES (2, 100, 5)",
			"INSERT INTO au (id, u, k) VALUES (1, 200, 6)",
		},
		"INSERT INTO au (id, u, k) VALUES (3, 200, 7)",
		2,
	)
}

// BuildAgain with writer ON must leave zero orphan cells after same-key
// DELETE+INSERT (large -> NULL, large -> inline, large -> different large) and
// in-place shrink (large -> inline).
func TestBuildAgainDeleteInsertAndShrinkNoOrphanCell(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	bigA := string(bytes.Repeat([]byte("a"), 20<<10))
	bigB := string(bytes.Repeat([]byte("b"), 24<<10))
	for _, tc := range []struct {
		name  string
		steps []queryprocessor.Step
	}{
		{"delete_insert_null", []queryprocessor.Step{
			{SQL: "DELETE FROM au WHERE id = 1"},
			{SQL: "INSERT INTO au (id, big) VALUES (1, NULL)"},
		}},
		{"delete_insert_inline", []queryprocessor.Step{
			{SQL: "DELETE FROM au WHERE id = 1"},
			{SQL: "INSERT INTO au (id, big) VALUES (1, $p1)", Params: queryprocessor.ParamMap{"p1": pv(types.BytesValue("tiny"))}},
		}},
		{"delete_insert_different_large", []queryprocessor.Step{
			{SQL: "DELETE FROM au WHERE id = 1"},
			{SQL: "INSERT INTO au (id, big) VALUES (1, $p1)", Params: queryprocessor.ParamMap{"p1": pv(types.BytesValue(bigB))}},
		}},
		{"inplace_shrink_inline", []queryprocessor.Step{
			{SQL: "UPDATE au SET big = $p1 WHERE id = 1", Params: queryprocessor.ParamMap{"p1": pv(types.BytesValue("tiny"))}},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := openColNodeWith(t, nil, 64)
			c.ddl(
				"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
				"CREATE TABLE au (tn tk_string, id INT64, big Nullable(BYTES), PRIMARY KEY (id)) TENANT KEY (tn)",
			)
			tns, shards := c.tenants(1, true)
			tn, sh := tns[0], shards[0]
			if _, err := c.p.ExecuteTx(t.Context(), tn, []queryprocessor.Step{
				{SQL: "INSERT INTO au (id, big) VALUES (1, $p1)", Params: queryprocessor.ParamMap{"p1": pv(types.BytesValue(bigA))}},
			}, nil, nil); err != nil {
				t.Fatal(err)
			}
			rowwrite.ResetRebuildStatsForTest()
			if err := c.p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
				for _, s := range tc.steps {
					if _, err := it.Execute(s); err != nil {
						return queryprocessor.Rollback, err
					}
				}
				_, meta, err := c.p.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{{SQL: "ALTER TABLE au ADD COLUMN extra Nullable(INT64) DEFAULT 7"}}, nil, nil)
				if err != nil {
					return queryprocessor.Rollback, err
				}
				return queryprocessor.Commit, c.n.syncer.SyncShardsTo(t.Context(), meta.CatalogVersion, sh.id)
			}); err != nil {
				t.Fatalf("tx: %v", err)
			}
			if calls, _ := rowwrite.RebuildStatsForTest(); calls < 1 {
				t.Fatalf("expected BuildAgain to run, got calls=%d", calls)
			}
			verifyShardView(t, sh)
		})
	}
}

// BuildAgain on 32 rows holding 100 KB indexed Array(STRING) must keep peak
// cell memory bounded to one row and leave zero row_cell mismatches.
func TestBuildAgainStreamingIndexedArray(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	c := openColNodeWith(t, nil, 64)
	c.ddl(
		"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE au_arr (tn tk_string, id INT64, k INT64, arr Array(STRING), PRIMARY KEY (id), INDEX (arr)) TENANT KEY (tn)",
	)
	tns, shards := c.tenants(1, true)
	tn, sh := tns[0], shards[0]
	el := make([]types.Value, 100)
	for i := range el {
		el[i] = types.StringValue(fmt.Sprintf("%04d-%s", i, strings.Repeat("a", 1000)))
	}
	for i := int64(1); i <= 32; i++ {
		if _, err := c.p.ExecuteTx(t.Context(), tn, []queryprocessor.Step{
			{SQL: "INSERT INTO au_arr (id, k, arr) VALUES ($p1, 1, $p2)", Params: queryprocessor.ParamMap{
				"p1": pv(types.Int64Value(i)),
				"p2": pv(types.ArrayValue(el)),
			}},
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	rowwrite.ResetRebuildStatsForTest()
	if err := c.p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "UPDATE au_arr SET k = 2"}); err != nil {
			return queryprocessor.Rollback, err
		}
		_, meta, err := c.p.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{{SQL: "ALTER TABLE au_arr ADD COLUMN extra Nullable(INT64) DEFAULT 7"}}, nil, nil)
		if err != nil {
			return queryprocessor.Rollback, err
		}
		return queryprocessor.Commit, c.n.syncer.SyncShardsTo(t.Context(), meta.CatalogVersion, sh.id)
	}); err != nil {
		t.Fatalf("tx: %v", err)
	}
	calls, peak := rowwrite.RebuildStatsForTest()
	if calls < 1 || peak == 0 || peak > 512<<10 {
		t.Fatalf("BuildAgain indexed Array stats: calls=%d peak=%d, want calls>=1 and 0 < peak <= 512 KiB", calls, peak)
	}
	verifyShardView(t, sh)
}

// ComputeSharedDataDelta and tx write accounting must match with cell splitting
// ON vs OFF across SHARED insert, update, and delete.
func TestComputeSharedDataDeltaAndTxWritesSplitParity(t *testing.T) {
	measure := func(split bool) (deltas []int64) {
		var restore func()
		if split {
			restore = codec.SetCellSplitForTest(int(codec.CellMinimum))
		} else {
			restore = codec.SetCellSplitForTest(0)
		}
		defer restore()

		c := openColNodeWith(t, nil, 64)
		c.ddl("CREATE TABLE sh_d (id INT64, b BYTES, PRIMARY KEY (id)) SHARED")
		big1 := types.BytesValue(string(bytes.Repeat([]byte("1"), 20<<10)))
		big2 := types.BytesValue(string(bytes.Repeat([]byte("2"), 28<<10)))
		steps := [][]queryprocessor.Step{
			{{SQL: "INSERT INTO sh_d (id, b) VALUES (1, $p1)", Params: queryprocessor.ParamMap{"p1": pv(big1)}}},
			{{SQL: "UPDATE sh_d SET b = $p1 WHERE id = 1", Params: queryprocessor.ParamMap{"p1": pv(big2)}}},
			{{SQL: "DELETE FROM sh_d WHERE id = 1"}},
		}
		var prevBytes int64
		for _, st := range steps {
			if _, err := c.p.ExecuteTx(t.Context(), tenant.Key{}, st, nil, nil); err != nil {
				t.Fatal(err)
			}
			var rows collectRows
			if err := c.p.Query(t.Context(), tenant.Key{}, "SELECT size_bytes FROM system.table_stats WHERE table_name = 'sh_d'", nil, &rows); err != nil {
				t.Fatal(err)
			}
			cur := int64(rows.rows[0][0].AsUint64())
			deltas = append(deltas, cur-prevBytes)
			prevBytes = cur
		}
		// Also verify ComputeSharedDataDelta directly on a log entry delta for
		// a 20 KiB insert (kills M14 even independently of table_stats).
		v, err := c.n.global.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		mv, err := c.n.meta.machine.Views().View()
		if err != nil {
			_ = v.Close()
			t.Fatal(err)
		}
		target, _, err := catalog.Get(mv.Get).Name(catalog.PublicID, "sh_d")
		if err != nil {
			_ = mv.Close()
			_ = v.Close()
			t.Fatal(err)
		}
		desc, _, err := catalog.Get(mv.Get).Descriptor(target.ID)
		if err != nil {
			_ = mv.Close()
			_ = v.Close()
			t.Fatal(err)
		}
		def := desc.(*catalog.Table)
		ct := codec.Prepare(catalog.TableRef{Def: def, Name: "public.sh_d"})
		r, err := codec.Encode(ct, []types.Value{types.Int64Value(9), big1})
		if err != nil {
			_ = mv.Close()
			_ = v.Close()
			t.Fatal(err)
		}
		req := commitrequest.Request{
			Mutations: []logentry.Mutation{logentry.TablePut{Key: r.Key(), Value: r.Value()}},
		}
		var txWrites []int64
		for _, cell := range r.Cells() {
			ck, cerr := rowvalue.CellKey(r.Key(), uint32(cell.ColumnID))
			if cerr != nil {
				_ = mv.Close()
				_ = v.Close()
				t.Fatal(cerr)
			}
			req.Mutations = append(req.Mutations, logentry.TablePut{Key: ck, Value: cell.Payload})
		}
		var acctWrites int64
		for _, m := range req.Mutations {
			if p, ok := m.(logentry.TablePut); ok {
				acctWrites += account.WriteSize(p.Key, p.Value)
			}
		}
		txWrites = append(txWrites, acctWrites)
		if err := queryprocessor.ComputeSharedDataDelta(&req, v.Get, catalog.Get(mv.Get)); err != nil {
			_ = mv.Close()
			_ = v.Close()
			t.Fatal(err)
		}
		_ = mv.Close()
		_ = v.Close()
		deltas = append(deltas, req.SharedDataDelta, txWrites[0])
		return deltas
	}
	off := measure(false)
	on := measure(true)
	for i := range off {
		if on[i] != off[i] {
			t.Fatalf("delta[%d] mismatch: split=%d inline=%d (all split=%v inline=%v)", i, on[i], off[i], on, off)
		}
	}
	if on[3] < 20<<10 {
		t.Fatalf("ComputeSharedDataDelta = %d, want >= 20 KiB", on[3])
	}
}
