package check

import (
	"maps"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"google.golang.org/protobuf/proto"
)

func encodeCounterFixture(t *testing.T, n uint64) []byte {
	t.Helper()
	b, err := proto.Marshal(&internalv1.AutoIncrementCounter{HighestNumber: n})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func encodeRowIDCounterFixture(t *testing.T, n uint64) []byte {
	t.Helper()
	b, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: n})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func applyTableFixture(t *testing.T, m *txmodel.Model, lsn logentry.LSN, name string, tbl *catalog.Table, rows ...[]history.Value) {
	t.Helper()
	ch := txmodel.NewEntryChanges()
	ch.Names[name] = tbl.ID
	ch.Tables[tbl.ID] = tbl
	for _, row := range rows {
		rawKey, err := txmodel.RowRawKey(tbl, row)
		if err != nil {
			t.Fatalf("RowRawKey(%s): %v", name, err)
		}
		rk, err := sqlmodel.RowKey(tbl, row)
		if err != nil {
			t.Fatalf("RowKey(%s): %v", name, err)
		}
		ch.Puts[string(rawKey)] = nil
		ch.RowTables[string(rawKey)] = tbl
		ch.Stored[string(rawKey)] = txmodel.StoredRow{Key: rk, Values: row, RowID: 0}
	}
	if err := m.Apply(lsn, ch, nil); err != nil {
		t.Fatalf("Apply(%s, %d): %v", name, lsn, err)
	}
}

func applyVersionsFixture(t *testing.T, m *txmodel.Model, versions map[string][]*txmodel.TableVersion) {
	t.Helper()
	type verEvent struct {
		lsn  logentry.LSN
		name string
		tv   *txmodel.TableVersion
	}
	var events []verEvent
	for _, name := range slices.Sorted(maps.Keys(versions)) {
		for _, tv := range versions[name] {
			events = append(events, verEvent{lsn: tv.LSN, name: name, tv: tv})
		}
	}
	slices.SortStableFunc(events, func(a, b verEvent) int {
		if a.lsn < b.lsn {
			return -1
		}
		if a.lsn > b.lsn {
			return 1
		}
		return 0
	})
	byLSN := map[logentry.LSN][]verEvent{}
	var lsns []logentry.LSN
	for _, ev := range events {
		if _, ok := byLSN[ev.lsn]; !ok {
			lsns = append(lsns, ev.lsn)
		}
		byLSN[ev.lsn] = append(byLSN[ev.lsn], ev)
	}
	stubID := catalog.ObjectID(90000)
	stubFor := map[string]*catalog.Table{}
	liveTable := map[string]*catalog.Table{}
	liveRows := map[catalog.ObjectID]map[string]bool{}
	for _, lsn := range lsns {
		ch := txmodel.NewEntryChanges()
		for _, ev := range byLSN[lsn] {
			if ev.tv.Table == nil {
				if _, ok := liveTable[ev.name]; ok {
					ch.Deletes = append(ch.Deletes, catalog.NameKey(catalog.PublicID, ev.name))
					delete(liveTable, ev.name)
					continue
				}
				stub := stubFor[ev.name]
				if stub == nil {
					stubID++
					stub = catalog.NewTable(stubID)
					k, err := stub.AddColumn("k", types.Of(types.Int64))
					if err != nil {
						t.Fatal(err)
					}
					if err := stub.SetPrimaryKey(ev.name+"_pk", []catalog.ColumnID{k}); err != nil {
						t.Fatal(err)
					}
					stubFor[ev.name] = stub
				}
				ch.Names[ev.name] = stub.ID
				ch.Tables[stub.ID] = stub
				liveTable[ev.name] = stub
				continue
			}
			tbl := ev.tv.Table
			ch.Names[ev.name] = tbl.ID
			ch.Tables[tbl.ID] = tbl
			liveTable[ev.name] = tbl
			nextKeys := make(map[string]bool, len(ev.tv.Rows))
			for _, row := range ev.tv.Rows {
				rawKey, err := txmodel.RowRawKey(tbl, row)
				if err != nil {
					t.Fatalf("RowRawKey(%s): %v", ev.name, err)
				}
				rk, err := sqlmodel.RowKey(tbl, row)
				if err != nil {
					t.Fatalf("RowKey(%s): %v", ev.name, err)
				}
				keyStr := string(rawKey)
				nextKeys[keyStr] = true
				ch.Puts[keyStr] = nil
				ch.RowTables[keyStr] = tbl
				ch.Stored[keyStr] = txmodel.StoredRow{Key: rk, Values: row, RowID: 0}
			}
			for oldKey := range liveRows[tbl.ID] {
				if !nextKeys[oldKey] {
					ch.Deletes = append(ch.Deletes, []byte(oldKey))
				}
			}
			liveRows[tbl.ID] = nextKeys
		}
		if err := m.Apply(lsn, ch, nil); err != nil {
			t.Fatalf("Apply(lsn %d): %v", lsn, err)
		}
	}
}
