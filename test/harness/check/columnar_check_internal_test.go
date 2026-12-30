package check

import (
	"bytes"
	"crypto/sha256"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

func openMarkedStringColumnarMachine(t *testing.T, payload []byte) (*statemachine.Machine, codec.Table, *colTenantState, map[string]*colTenantState, []byte, []byte, rowvalue.Mark, []byte, []types.Value) {
	t.Helper()
	def := catalog.NewTable(77)
	pk, err := def.AddColumn("id", types.Of(types.Bytes))
	if err != nil {
		t.Fatal(err)
	}
	bodyCol, err := def.AddColumn("body", types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("pk", []catalog.ColumnID{pk}); err != nil {
		t.Fatal(err)
	}
	// Escaped zero bytes make CountedSize(rk, rv) exceed ValuesMemorySize,
	// so RowMemorySize distinguishes CountedSize from raw len(rk)+len(rv).
	pkVal := types.BytesValue(string(make([]byte, 200)))
	tbl := codec.Table{TableRef: catalog.TableRef{Def: def}}
	rk, err := tbl.RowKey([]types.Value{pkVal})
	if err != nil {
		t.Fatal(err)
	}
	prefix, err := tablekey.TableRowPrefix(def.ID, keyspace.Tenant{})
	if err != nil {
		t.Fatal(err)
	}
	group := tablekey.TableRowGroupSpan(def.ID).Start
	enc := string(prefix[len(group):])
	pkBytes := bytes.Clone(rk[len(prefix):])

	var strPrefix [rowvalue.MarkStringPrefixBytes]byte
	copy(strPrefix[:], payload[:rowvalue.MarkStringPrefixBytes])
	mark := rowvalue.Mark{
		EncodedLength: uint64(len(payload)),
		MemorySize:    uint64(types.ValueSlotBytes + len(payload)),
		SHA256:        sha256.Sum256(payload),
		HasPrefix:     true,
		StringPrefix:  strPrefix,
	}
	rv := rowvalue.EncodeMarkField(rowvalue.AppendRowIDPrefix(nil, 42), uint32(bodyCol), mark)
	ck, err := rowvalue.CellKey(rk, uint32(bodyCol))
	if err != nil {
		t.Fatal(err)
	}

	m, err := statemachine.Open(vfs.NewMem(), "col_cell", statemachine.Options{
		Tables:  kv.Options{Clock: clock.Real{}, Timeline: kv.InspectMode{}},
		Streams: stream.Options{Timeline: stream.InspectMode{}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cerr := m.Close(); cerr != nil {
			t.Errorf("Close: %v", cerr)
		}
	})
	encEntry, err := logentry.EncodeEntry(logentry.Entry{
		LSN:        1,
		LeaderTime: ids.StampOf(time.Unix(1, 0).UTC()),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: rk, Value: rv},
			logentry.TablePut{Key: ck, Value: payload},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(1, encEntry); err != nil {
		t.Fatal(err)
	}
	ts := &colTenantState{prefix: prefix}
	return m, tbl, ts, map[string]*colTenantState{enc: ts}, rk, rv, mark, pkBytes, []types.Value{pkVal, types.StringValue(string(payload))}
}

func TestColumnarCheckMarkedStringRow(t *testing.T) {
	t.Run("checkFileRow uses CountedSize and viewLookup", func(t *testing.T) {
		payload := append(bytes.Repeat([]byte("a"), rowvalue.MarkStringPrefixBytes), bytes.Repeat([]byte("b"), 600-rowvalue.MarkStringPrefixBytes)...)
		m, tbl, ts, _, rk, rv, _, pkBytes, rowVals := openMarkedStringColumnarMachine(t, payload)
		wantKVBytes := uint32(account.RowMemorySize(int(rowvalue.CountedSize(rk, rv)), rowVals))
		if wantKVBytes == uint32(account.RowMemorySize(len(rk)+len(rv), rowVals)) {
			t.Fatalf("expected RowMemorySize with CountedSize to differ from raw KV length")
		}
		v, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := v.Close(); cerr != nil {
				t.Errorf("View.Close: %v", cerr)
			}
		}()
		fr := &fileRow{
			rowID:   42,
			pk:      pkBytes,
			kvBytes: wantKVBytes,
			values: map[uint64]projValue{
				2: {kind: colpart.KindString, oversized: true},
			},
		}
		var msgs []string
		same, err := checkFileRow(v, tbl, ts, fr, true, func(inv, format string, args ...any) {
			msgs = append(msgs, inv+": "+format)
		})
		if err != nil {
			t.Fatalf("checkFileRow: %v", err)
		}
		if !same || len(msgs) != 0 {
			t.Fatalf("checkFileRow = (%v, %v), want (true, empty)", same, msgs)
		}
	})

	t.Run("encodeAgain uses CountedSize, viewLookup, and marked STRING prefix", func(t *testing.T) {
		// 200 bytes exceeds the mark size (~105 B) while staying under
		// colpart.MaxStringBytes (256 B), so both CountedSize and the
		// marked-STRING Oversized branch affect the sealed .cpart hash.
		payload := append(bytes.Repeat([]byte("p"), rowvalue.MarkStringPrefixBytes), bytes.Repeat([]byte("q"), 200-rowvalue.MarkStringPrefixBytes)...)
		m, tbl, _, tenants, rk, rv, mark, pkBytes, rowVals := openMarkedStringColumnarMachine(t, payload)
		wantKVBytes := uint32(account.RowMemorySize(int(rowvalue.CountedSize(rk, rv)), rowVals))
		if wantKVBytes == uint32(account.RowMemorySize(len(rk)+len(rv), rowVals)) {
			t.Fatalf("expected RowMemorySize with CountedSize to differ from raw KV length")
		}
		v, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := v.Close(); cerr != nil {
				t.Errorf("View.Close: %v", cerr)
			}
		}()
		var enc string
		for k := range tenants {
			enc = k
		}
		fp := filePart{
			rows: []*fileRow{{
				enc:   enc,
				rowID: 42,
				pk:    pkBytes,
			}},
		}
		gotHash, err := encodeAgain(v, tbl, tbl.Def, fp, tenants)
		if err != nil {
			t.Fatalf("encodeAgain: %v", err)
		}

		store, err := columnar.Open(vfs.NewMem(), "want", nil, columnar.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := store.Close(); cerr != nil {
				t.Errorf("store.Close: %v", cerr)
			}
		}()
		cols, _ := projectedColumns(tbl.Def)
		emitted := false
		built, err := store.BuildSeal(ids.ObjectID(tbl.Def.ID), cols, func(r *colpart.Row) (bool, error) {
			if emitted {
				return false, nil
			}
			emitted = true
			r.EncTenant = []byte(enc)
			r.RowID = ids.RowID(42)
			r.PK = pkBytes
			r.KVBytes = wantKVBytes
			r.Values = []colpart.Value{
				{Oversized: true, String: slices.Clone(mark.StringPrefix[:])},
			}
			return true, nil
		})
		if err != nil {
			t.Fatalf("BuildSeal: %v", err)
		}
		if len(built) != 1 || gotHash != built[0].Hash {
			t.Fatalf("encodeAgain hash = %x, want %x", gotHash, built[0].Hash)
		}
	})
}
