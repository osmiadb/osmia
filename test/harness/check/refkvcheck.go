package check

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

// refKVRootBytes is the size of the root of the projection of the SHARED
// tables (RefKV), which its store keeps as its applied record: the LSNs of
// the last entry that changed its keys, of the last entry of the Global
// Shard that it holds, and of the catalog version there, and the bytes of
// the data of the SHARED tables, each in 8 bytes, big-endian.
const refKVRootBytes = 32

// RefKVKey reports whether the key of the state of the Global Shard is a
// key of the projection of the SHARED tables: a key of the catalog, or a key
// of a table of shared of a kind that the projection holds.
func RefKVKey(key []byte, shared map[uint64]bool) bool {
	kind, found := keys.KindOf(key)
	if !found {
		return false
	}
	if kind.Catalog() {
		return true
	}
	if !txmodel.InProjection(kind) {
		return false
	}
	_, id, ok := keyspace.GroupID(key)
	return ok && shared[id]
}

// CheckRefKV checks OP-3 on the projection of the SHARED tables (RefKV)
// that a server keeps in the directory dir at its stop, against
// global, the state of the Global Shard at globalLSN from the committed
// entries. A projection whose root is at globalLSN holds, byte for byte,
// the keys and the values of the catalog and of the SHARED tables of
// global, and the bytes of the data of the SHARED tables in its root. A
// root before globalLSN is no violation, as the next start rebuilds the
// projection from the Global Shard, and matched is then false; a root
// after it is a violation. It returns an error when the store of the
// projection does not open or read.
func CheckRefKV(dir string, global history.Model, globalLSN logentry.LSN) (vs []history.Violation, matched bool, err error) {
	store, err := kv.Open(vfs.OS{}, dir, kv.Options{Clock: clock.Real{}, Group: keyspace.Group, Timeline: kv.InspectMode{}})
	if err != nil {
		return nil, false, fmt.Errorf("open the projection of the SHARED tables: %w", err)
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	root, err := store.Applied()
	if err != nil {
		return nil, false, fmt.Errorf("read the root of the projection of the SHARED tables: %w", err)
	}
	if len(root) != refKVRootBytes {
		return []history.Violation{ShardViolation("OP-3", "the root of the projection of the SHARED tables has %d bytes, and a root has %d", len(root), refKVRootBytes)}, false, nil
	}
	published := logentry.LSN(binary.BigEndian.Uint64(root[8:]))
	rootBytes := int64(binary.BigEndian.Uint64(root[24:]))
	switch {
	case published > globalLSN:
		return []history.Violation{ShardViolation("OP-3", "the projection of the SHARED tables holds the Global Shard up to LSN %d, and the Global Shard is at LSN %d", published, globalLSN)}, false, nil
	case published < globalLSN:
		return nil, false, nil
	}
	shared := map[uint64]bool{}
	scan := func(lower, upper []byte, fn func(key, value []byte) error) error {
		for _, k := range slices.Sorted(maps.Keys(global.Tables)) {
			if k >= string(lower) && (upper == nil || k < string(upper)) {
				if err := fn([]byte(k), []byte(global.Tables[k])); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := catalog.Scan(scan).SharedTables(func(id catalog.ObjectID) error {
		shared[uint64(id)] = true
		return nil
	}); err != nil {
		return nil, false, fmt.Errorf("read the SHARED tables of the Global Shard: %w", err)
	}
	want := map[string]string{}
	var dataBytes int64
	for _, k := range slices.Sorted(maps.Keys(global.Tables)) {
		if !RefKVKey([]byte(k), shared) {
			continue
		}
		want[k] = global.Tables[k]
		if kind, _ := keys.KindOf([]byte(k)); !kind.Catalog() {
			dataBytes += rowvalue.CountedSize([]byte(k), []byte(want[k]))
		}
	}
	got := map[string]string{}
	if err := store.Scan([]byte{0}, nil, func(key, value []byte) error {
		got[string(key)] = string(value)
		return nil
	}); err != nil {
		return nil, false, fmt.Errorf("read the projection of the SHARED tables: %w", err)
	}
	vs = append(vs, checkRefKVRowCells(got, globalLSN)...)
	var missing, extra, differ []string
	for _, k := range slices.Sorted(maps.Keys(want)) {
		v, ok := got[k]
		switch {
		case !ok:
			missing = append(missing, fmt.Sprintf("%x", k))
		case v != want[k]:
			differ = append(differ, fmt.Sprintf("%x", k))
		}
	}
	for _, k := range slices.Sorted(maps.Keys(got)) {
		if _, ok := want[k]; !ok {
			extra = append(extra, fmt.Sprintf("%x", k))
		}
	}
	report := func(what string, ks []string) {
		if len(ks) > 0 {
			vs = append(vs, ShardViolation("OP-3", "the projection of the SHARED tables at LSN %d %s: %d keys, such as %s", globalLSN, what, len(ks), ks[0]))
		}
	}
	report("lacks keys of the catalog and of the SHARED tables of the Global Shard", missing)
	report("has other values than the Global Shard at keys of the catalog and of the SHARED tables", differ)
	report("has keys that the catalog and the SHARED tables of the Global Shard do not have", extra)
	if rootBytes != dataBytes {
		vs = append(vs, ShardViolation("OP-3", "the root of the projection of the SHARED tables at LSN %d counts %d bytes of their data, and the SHARED tables of the Global Shard hold %d", globalLSN, rootBytes, dataBytes))
	}
	return vs, len(vs) == 0, nil
}
