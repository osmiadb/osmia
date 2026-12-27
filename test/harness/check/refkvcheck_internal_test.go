package check

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
)

// The checker takes the kinds of the projection from the model. It agrees
// with the model and with the row data of production on every kind outside
// the catalog.
func TestRefKVKeyAgreesWithRowDataKinds(t *testing.T) {
	const id = 7
	shared := map[uint64]bool{id: true}
	// Each kind that groups its keys by table holds the ID in the same form.
	suffix := tablekey.TableRowGroupSpan(id).Start[len(keys.TableRow.Tag()):]
	for _, kind := range keys.Kinds() {
		if kind.Catalog() {
			continue
		}
		key := append(kind.Tag(), suffix...)
		got := RefKVKey(key, shared)
		if want := catalog.IsRowDataKind(kind); got != want {
			t.Errorf("kind %s: RefKVKey = %t, catalog.IsRowDataKind = %t", kind.Name(), got, want)
		}
		if want := txmodel.InProjection(kind); got != want {
			t.Errorf("kind %s: RefKVKey = %t, txmodel.InProjection = %t", kind.Name(), got, want)
		}
		if RefKVKey(key, map[uint64]bool{id + 1: true}) {
			t.Errorf("kind %s: RefKVKey holds a key of a table that is not SHARED", kind.Name())
		}
	}
}

func TestCheckRefKVReportsRowCellDefects(t *testing.T) {
	rk, rv, ck, payload := buildRowCellPairFixture(t)
	badPayload := bytes.Clone(payload)
	badPayload[0] ^= 0xff

	for _, tc := range []struct {
		name    string
		entries map[string]string
		wantErr string
	}{
		{
			name:    "clean",
			entries: map[string]string{string(rk): string(rv), string(ck): string(payload)},
		},
		{
			name:    "missing cell",
			entries: map[string]string{string(rk): string(rv)},
			wantErr: "missing row_cell " + hex.EncodeToString(ck),
		},
		{
			name:    "orphan cell",
			entries: map[string]string{string(ck): string(payload)},
			wantErr: "orphan row_cell " + hex.EncodeToString(ck),
		},
		{
			name:    "wrong bytes",
			entries: map[string]string{string(rk): string(rv), string(ck): string(badPayload)},
			wantErr: "row_cell " + hex.EncodeToString(ck) + " SHA-256 mismatch",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refDir := filepath.Join(t.TempDir(), "ref_kv")
			store, err := kv.Open(vfs.OS{}, refDir, kv.Options{Clock: clock.Real{}, Group: keyspace.Group})
			if err != nil {
				t.Fatalf("kv.Open: %v", err)
			}
			var b kv.Batch
			for k, v := range tc.entries {
				b.Set([]byte(k), []byte(v))
			}
			var rootRec [refKVRootBytes]byte
			binary.BigEndian.PutUint64(rootRec[8:], 1)
			b.SetApplied(rootRec[:])
			if err := store.Write(&b); err != nil {
				t.Fatalf("Write: %v", err)
			}
			if err := store.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			vs, _, err := CheckRefKV(refDir, history.Model{}, 1)
			if err != nil {
				t.Fatalf("CheckRefKV: %v", err)
			}
			if tc.wantErr == "" {
				for _, v := range vs {
					if strings.Contains(v.Message, "row_cell ") {
						t.Fatalf("unexpected row_cell violation: %+v", vs)
					}
				}
				return
			}
			if !slices.ContainsFunc(vs, func(v history.Violation) bool {
				return v.Invariant == "OP-3" && strings.Contains(v.Message, tc.wantErr)
			}) {
				t.Fatalf("CheckRefKV violations = %+v, want OP-3 containing %q", vs, tc.wantErr)
			}
		})
	}
}
