package harness

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/stamp"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

func TestSnapshotTableRowsByNameRowCell(t *testing.T) {
	def := catalog.NewTable(93)
	def.Shared = true
	pk, err := def.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	bodyCol, err := def.AddColumn("body", types.Of(types.Bytes))
	if err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("pk", []catalog.ColumnID{pk}); err != nil {
		t.Fatal(err)
	}
	rk, err := codec.Table{Def: def}.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	ck, err := rowvalue.CellKey(rk, uint32(bodyCol))
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("c"), 600)
	tablesByID := map[ids.ObjectID]*catalog.Table{def.ID: def}
	tableNames := map[ids.ObjectID]string{def.ID: "docs"}
	want := map[string]bool{"docs": true}

	openWith := func(t *testing.T, muts ...logentry.Mutation) *statemachine.Machine {
		t.Helper()
		m, err := statemachine.Open(vfs.NewMem(), "clone_cell", statemachine.Options{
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
		enc, err := logentry.EncodeEntry(logentry.Entry{
			LSN:        1,
			LeaderTime: ids.StampOf(time.Unix(1, 0).UTC()),
			Mutations:  muts,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(1, enc); err != nil {
			t.Fatal(err)
		}
		return m
	}

	t.Run("includes row_cell keys", func(t *testing.T) {
		m := openWith(t,
			logentry.TablePut{Key: rk, Value: []byte{1}},
			logentry.TablePut{Key: ck, Value: payload},
		)
		got, err := snapshotTableRowsByName(m, tablesByID, tableNames, want)
		if err != nil {
			t.Fatalf("snapshotTableRowsByName: %v", err)
		}
		if !bytes.Equal(got["docs"][string(ck)], payload) {
			t.Fatalf("snapshot missing or mismatched row_cell %x", ck)
		}
	})

	t.Run("returns error on malformed row_cell key", func(t *testing.T) {
		badKey := append(bytes.Clone(keys.RowCell.Tag()), 0xff)
		m := openWith(t, logentry.TablePut{Key: badKey, Value: []byte{1}})
		if _, err := snapshotTableRowsByName(m, tablesByID, tableNames, want); err == nil {
			t.Fatal("expected error for malformed row_cell key, got nil")
		}
	})

	t.Run("returns error on malformed table_row key", func(t *testing.T) {
		badKey := append(bytes.Clone(keys.TableRow.Tag()), 0xff)
		m := openWith(t, logentry.TablePut{Key: badKey, Value: []byte{1}})
		if _, err := snapshotTableRowsByName(m, tablesByID, tableNames, want); err == nil {
			t.Fatal("expected error for malformed table_row key, got nil")
		}
	})
}

func TestCheckClonedSigningKey(t *testing.T) {
	var srcKey, dstKey, zeroKey [stamp.SigningKeySize]byte
	for i := range srcKey {
		srcKey[i] = byte(i + 1)
		dstKey[i] = byte(i + 65)
	}
	for _, tc := range []struct {
		name       string
		cloneRaw   []byte
		srcRaw     []byte
		wantSubstr string
	}{
		{"valid_rotated", dstKey[:], srcKey[:], ""},
		{"clone_missing", nil, srcKey[:], "cloned meta stamp_signing_key invalid"},
		{"clone_zero", zeroKey[:], srcKey[:], "cloned meta stamp_signing_key invalid"},
		{"clone_short", dstKey[:stamp.SigningKeySize-1], srcKey[:], "cloned meta stamp_signing_key invalid"},
		{"source_missing", dstKey[:], nil, "source meta stamp_signing_key invalid"},
		{"source_zero", dstKey[:], zeroKey[:], "source meta stamp_signing_key invalid"},
		{"unrotated_matches_source", srcKey[:], srcKey[:], "cloned stamp_signing_key matches source"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vs := checkClonedSigningKey(tc.cloneRaw, tc.srcRaw)
			if tc.wantSubstr == "" {
				if len(vs) != 0 {
					t.Fatalf("checkClonedSigningKey(%s) = %v, want no violations", tc.name, vs)
				}
				return
			}
			if len(vs) != 1 || vs[0].Invariant != "OP-2" || !strings.Contains(vs[0].Message, tc.wantSubstr) {
				t.Fatalf("checkClonedSigningKey(%s) = %v, want 1 OP-2 violation containing %q", tc.name, vs, tc.wantSubstr)
			}
		})
	}
}
