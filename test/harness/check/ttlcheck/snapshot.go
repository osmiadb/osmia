package ttlcheck

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

type kvVersion struct {
	lsn logentry.LSN
	val opt.Val[[]byte]
}

func recordVersion(hist map[string][]kvVersion, ks string, lsn logentry.LSN, val opt.Val[[]byte]) {
	vs := hist[ks]
	if n := len(vs); n > 0 && vs[n-1].lsn == lsn {
		vs[n-1].val = val
		return
	}
	hist[ks] = append(vs, kvVersion{lsn: lsn, val: val})
}

func lookupVersion(vs []kvVersion, lsn logentry.LSN) ([]byte, bool) {
	n := len(vs)
	if n == 0 {
		return nil, false
	}
	if vs[n-1].lsn <= lsn {
		return vs[n-1].val.Get()
	}
	i, found := slices.BinarySearchFunc(vs, lsn, func(v kvVersion, target logentry.LSN) int {
		return cmp.Compare(v.lsn, target)
	})
	if found {
		return vs[i].val.Get()
	}
	if i == 0 {
		return nil, false
	}
	return vs[i-1].val.Get()
}

type shardKV struct {
	rows          map[ids.ObjectID]map[string][]byte
	cells         map[string][]byte
	fences        map[string]keyspace.TenantFence
	fwdChunks     map[string][]byte
	revEntries    map[string][]byte
	uniqueEntries map[string]bool
	rowIDMaps     map[string][]byte
}

func newShardKV() *shardKV {
	return &shardKV{
		rows:          map[ids.ObjectID]map[string][]byte{},
		cells:         map[string][]byte{},
		fences:        map[string]keyspace.TenantFence{},
		fwdChunks:     map[string][]byte{},
		revEntries:    map[string][]byte{},
		uniqueEntries: map[string]bool{},
		rowIDMaps:     map[string][]byte{},
	}
}

type kvCellLookup struct {
	puts  map[string][]byte
	dels  map[string]bool
	prior map[string][]byte
}

func (l kvCellLookup) Lookup(key []byte) ([]byte, bool, error) {
	if v, ok := l.puts[string(key)]; ok {
		return v, true, nil
	}
	if l.dels[string(key)] {
		return nil, false, nil
	}
	if v, ok := l.prior[string(key)]; ok {
		return v, true, nil
	}
	return nil, false, nil
}

type versionedCellLookup struct {
	hist map[string][]kvVersion
	lsn  logentry.LSN
}

func (l versionedCellLookup) Lookup(key []byte) ([]byte, bool, error) {
	v, ok := lookupVersion(l.hist[string(key)], l.lsn)
	return v, ok, nil
}

func rowHasMark(raw []byte) bool {
	has := false
	_ = rowvalue.WalkMarks(raw, func(_ uint32, _ rowvalue.Mark) error {
		has = true
		return nil
	})
	return has
}

type ttlTablesSource struct {
	checker *Checker
	cat     *sqlmodel.Catalog
	shard   *shardKV
	global  *shardKV
	refLSN  opt.Val[logentry.LSN]
}

func (s *ttlTablesSource) Def(id ids.ObjectID) (*catalog.Table, bool) {
	t, _, ok := s.cat.TableByID(id)
	return t, ok
}

func (s *ttlTablesSource) tableKV(t *catalog.Table) *shardKV {
	if t.Shared && s.global != nil {
		return s.global
	}
	return s.shard
}

func (s *ttlTablesSource) Rows(id ids.ObjectID, tn string) ([]sqlmodel.Row, error) {
	t, ok := s.Def(id)
	if !ok {
		return nil, fmt.Errorf("%w: table %d", sqlmodel.ErrNoTable, id)
	}
	var out []sqlmodel.Row
	var decodeErr error
	visit := func(rk string, raw []byte, look codec.Lookup) bool {
		rkText, vals, _, err := checkcore.DecodeRowValues(t, []byte(rk), raw, look, codec.Every())
		if err != nil {
			decodeErr = fmt.Errorf("ttlcheck: decode table %d row %x: %w", id, rk, err)
			return false
		}
		if tn != "" {
			if rowTn, has := s.checker.layout.RowTenant(t, vals); has && rowTn != tn {
				return true
			}
		}
		out = append(out, sqlmodel.Row{Key: rkText, Values: vals})
		return true
	}
	if t.Shared && s.shard != s.global {
		if refLSN, has := s.refLSN.Get(); has {
			look := versionedCellLookup{hist: s.checker.globalCells, lsn: refLSN}
			rows := s.checker.globalRows[id]
			for _, rk := range slices.Sorted(maps.Keys(rows)) {
				if raw, exists := lookupVersion(rows[rk], refLSN); exists {
					if !visit(rk, raw, look) {
						return nil, decodeErr
					}
				}
			}
			slices.SortFunc(out, func(a, b sqlmodel.Row) int { return strings.Compare(a.Key, b.Key) })
			return out, nil
		}
	}
	kv := s.tableKV(t)
	rawRows := kv.rows[id]
	look := kvCellLookup{prior: kv.cells}
	out = make([]sqlmodel.Row, 0, len(rawRows))
	for _, rk := range slices.Sorted(maps.Keys(rawRows)) {
		if !visit(rk, rawRows[rk], look) {
			return nil, decodeErr
		}
	}
	slices.SortFunc(out, func(a, b sqlmodel.Row) int { return strings.Compare(a.Key, b.Key) })
	return out, nil
}

func (s *ttlTablesSource) Row(id ids.ObjectID, ref string) ([]history.Value, bool, error) {
	if _, ok := s.Def(id); !ok {
		return nil, false, fmt.Errorf("%w: table %d", sqlmodel.ErrNoTable, id)
	}
	rows, err := s.Rows(id, "")
	if err != nil {
		return nil, false, err
	}
	for _, r := range rows {
		if r.Key == ref {
			return r.Values, true, nil
		}
	}
	return nil, false, nil
}
