package tableproj

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

type smStorage struct {
	m   *statemachine.Machine
	lsn logentry.LSN
}

func newSMStorage(t *testing.T, dir string) (*smStorage, *statemachine.Machine) {
	t.Helper()
	ex := backgroundtest.New(t, clock.Real{})
	m, err := statemachine.Open(vfs.NewMem(), dir, statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: ex}})
	if err != nil {
		t.Fatalf("statemachine.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Errorf("m.Close: %v", err)
		}
	})
	return &smStorage{m: m}, m
}

func (s *smStorage) View() (snapshots.View, error) { return s.m.Views().View() }
func (s *smStorage) Wait(lsn logentry.LSN) <-chan struct{} {
	return s.m.Views().Wait(lsn)
}
func (s *smStorage) Applied() (logentry.LSN, error) { return s.m.Views().Applied() }

func (s *smStorage) apply(t *testing.T, muts ...logentry.Mutation) logentry.LSN {
	t.Helper()
	s.lsn++
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: ids.StampOf(time.Unix(1700000000+int64(s.lsn), 0).UTC()),
		Mutations:  muts,
	})
	if err != nil {
		t.Fatalf("logentry.EncodeEntry: %v", err)
	}
	if err := s.m.Apply(s.lsn, data); err != nil {
		t.Fatalf("m.Apply(%d): %v", s.lsn, err)
	}
	return s.lsn
}

type countStorage struct {
	snapshots.Storage
	scans    int
	gets     int
	descGets int
	onScan   func()
	onGet    func(key []byte)
	closeErr error
}

func (s *countStorage) View() (snapshots.View, error) {
	v, err := s.Storage.View()
	if err != nil {
		return nil, err
	}
	return countView{View: v, s: s}, nil
}

type countView struct {
	snapshots.View
	s *countStorage
}

func (v countView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.View.Scan(lower, upper, func(key, value []byte) error {
		v.s.scans++
		if v.s.onScan != nil {
			v.s.onScan()
		}
		return fn(key, value)
	})
}

func (v countView) Get(key []byte) ([]byte, bool, error) {
	v.s.gets++
	if bytes.HasPrefix(key, keys.Descriptor.Tag()) {
		v.s.descGets++
	}
	if v.s.onGet != nil {
		v.s.onGet(key)
	}
	return v.View.Get(key)
}

func (v countView) Close() error {
	return errors.Join(v.View.Close(), v.s.closeErr)
}

func mustValidName(t *testing.T, kind dberr.ConstMsg, name string) types.ValidName {
	t.Helper()
	vn, err := types.ParseName(kind, name)
	if err != nil {
		t.Fatalf("ParseName(%q, %q): %v", kind, name, err)
	}
	return vn
}

func mustJobID(n uint64) ids.JobID {
	var b [16]byte
	b[6] = 0x70
	b[8] = 0x80
	for i := range 8 {
		b[15-i] = byte(n >> (8 * i))
	}
	id, err := ids.JobIDFromBytes(b[:])
	if err != nil {
		panic(err)
	}
	return id
}

func makeTestTable(id ids.ObjectID, hasTTL, hasColTTL, nonPublicColTTL, hasTenant, shared bool, pending []catalog.PendingDDL, dmlRes opt.Val[catalog.DMLSlotReservation]) *catalog.Table {
	cols := []catalog.Column{
		{ID: 1, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
		{ID: 2, Name: "k", Type: types.Of(types.Int64), Stage: catalog.StagePublic},
	}
	maxCol := catalog.ColumnID(2)
	var tenantCol catalog.ColumnID
	var tenantType ids.TenantTypeID
	if hasTenant {
		maxCol++
		tenantCol = maxCol
		tenantType = 55
		cols = append(cols, catalog.Column{
			ID:    maxCol,
			Name:  "org",
			Type:  types.NominalOf(types.NominalTarget{ID: ids.ObjectID(tenantType), Schema: catalog.PublicName, Name: "org_id", IsTenant: true}, types.Of(types.String)),
			Stage: catalog.StagePublic,
		})
	}
	if hasColTTL || nonPublicColTTL {
		maxCol++
		stage := catalog.StagePublic
		var def *catalog.Expression
		if !hasColTTL && nonPublicColTTL {
			stage = catalog.StageWriteOnly
			def = &catalog.Expression{SQL: "'x'"}
			pending = append(pending, catalog.PendingBackfillColumn{
				Header:   catalog.PendingDDLHeader{JobID: mustJobID(1000 + uint64(id)), Stage: catalog.StageWriteOnly, StopSeq: 1},
				ColumnID: maxCol,
			})
		}
		cols = append(cols, catalog.Column{
			ID:      maxCol,
			Name:    "secret",
			Type:    typestest.Nullable(types.Of(types.String)),
			Stage:   stage,
			Default: def,
			TTL: opt.Some(catalog.ColumnTTLSpec{
				Expr:                catalog.Expression{SQL: "INTERVAL '1' DAY"},
				SetExpr:             catalog.Expression{SQL: "NULL"},
				ReferencedColumnIDs: []catalog.ColumnID{1},
			}),
		})
	}
	var indexes []catalog.Index
	var maxIdx catalog.IndexID
	for _, p := range pending {
		if ai, ok := p.(catalog.PendingAddIndex); ok {
			if ai.IndexID > maxIdx {
				maxIdx = ai.IndexID
			}
			indexes = append(indexes, catalog.Index{
				ID:         ai.IndexID,
				Column:     2,
				KeyVersion: catalog.NewEntryKeyVersion,
				Stage:      ai.Header.Stage,
			})
		}
	}
	tbl := &catalog.Table{
		ID: id,
		ColumnSchema: catalog.ColumnSchema{
			Columns:      cols,
			MaxColumnID:  maxCol,
			TenantColumn: tenantCol,
			TenantType:   tenantType,
		},
		PrimaryKey:     catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
		KeyVersion:     catalog.NewTableKeyVersion,
		MaxIndexID:     maxIdx,
		Indexes:        indexes,
		Shared:         shared && !hasTenant,
		PendingDDL:     pending,
		DMLReservation: dmlRes,
	}
	tbl.MaxConstraintID = 1
	if hasTTL {
		tbl.RowTTL = opt.Some(catalog.TableTTLSpec{
			Expr:                catalog.Expression{SQL: "INTERVAL '1' DAY"},
			ReferencedColumnIDs: []catalog.ColumnID{1},
		})
	}
	return tbl
}

func putNS(id ids.ObjectID, name string) []logentry.Mutation {
	nv, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindNamespace, ID: id})
	if err != nil {
		panic(err)
	}
	dv, err := catalog.EncodeDescriptor(&catalog.Namespace{ID: id})
	if err != nil {
		panic(err)
	}
	return []logentry.Mutation{
		logentry.TablePut{Key: catalog.NameKey(catalog.NoNamespace, name), Value: nv},
		logentry.TablePut{Key: catalog.DescriptorKey(id), Value: dv},
	}
}

func putTable(nsID ids.ObjectID, name string, tbl *catalog.Table) []logentry.Mutation {
	nv, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: tbl.ID})
	if err != nil {
		panic(err)
	}
	dv, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		panic(err)
	}
	return []logentry.Mutation{
		logentry.TablePut{Key: catalog.NameKey(nsID, name), Value: nv},
		logentry.TablePut{Key: catalog.DescriptorKey(tbl.ID), Value: dv},
	}
}

func putName(nsID ids.ObjectID, name string, kind catalog.ObjectKind, id ids.ObjectID) logentry.Mutation {
	nv, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: kind, ID: id})
	if err != nil {
		panic(err)
	}
	return logentry.TablePut{Key: catalog.NameKey(nsID, name), Value: nv}
}

func putStream(nsID ids.ObjectID, name string, id ids.ObjectID) []logentry.Mutation {
	nv, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindStream, ID: id})
	if err != nil {
		panic(err)
	}
	st := catalog.NewStream(id)
	st.Schema = catalog.EventSchema{
		ColumnSchema: catalog.ColumnSchema{
			Columns:     []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64), Stage: catalog.StagePublic}},
			MaxColumnID: 1,
		},
	}
	dv, err := catalog.EncodeDescriptor(st)
	if err != nil {
		panic(err)
	}
	return []logentry.Mutation{
		logentry.TablePut{Key: catalog.NameKey(nsID, name), Value: nv},
		logentry.TablePut{Key: catalog.DescriptorKey(id), Value: dv},
	}
}

type oracleSnapshot struct {
	ttl          []TTLTableCandidate
	pendingDDL   []PendingDDLCandidate
	crossTenant  []CrossTenantDMLCandidate
	missingErrID opt.Val[ids.ObjectID]
}

// referenceOracle mirrors catalog.ListObjects full-scan semantics without
// consulting Projection.
func referenceOracle(t *testing.T, storage snapshots.Storage, owns func(bool) bool) oracleSnapshot {
	t.Helper()
	v, err := storage.View()
	if err != nil {
		t.Fatalf("oracle View: %v", err)
	}
	defer func() {
		if cerr := v.Close(); cerr != nil {
			t.Fatalf("oracle Close: %v", cerr)
		}
	}()
	named, err := catalog.ListObjects[*catalog.Table](catalog.Scan(v.Scan), catalog.Get(v.Get))
	if err != nil {
		if ce, ok := errors.AsType[*catalog.CorruptObjectError](err); ok {
			if md, isMissing := ce.Failure.(catalog.CorruptMissingDefinition); isMissing {
				return oracleSnapshot{missingErrID: opt.Some(md.ObjectID)}
			}
		}
		t.Fatalf("oracle ListObjects: %v", err)
	}
	var out oracleSnapshot
	seenTTL := map[ids.ObjectID]TTLTableCandidate{}
	seenDDL := map[ids.ObjectID]PendingDDLCandidate{}
	for _, n := range named {
		tbl := n.Def
		if TableHasTTL(tbl) && owns(tbl.HasTenant()) {
			if _, exists := seenTTL[tbl.ID]; !exists {
				sn, _ := types.ParseName("schema", n.Namespace)
				on, _ := types.ParseName("object", n.Name)
				seenTTL[tbl.ID] = TTLTableCandidate{
					TableID:      tbl.ID,
					SchemaName:   n.Namespace,
					TableName:    n.Name,
					SchemaIdent:  dberr.IdentOf(sn),
					TableIdent:   dberr.IdentOf(on),
					HasTenant:    tbl.HasTenant(),
					TenantTypeID: tbl.TenantTypeID(),
					HasRowTTL:    tbl.RowTTL.IsSome(),
					IsShared:     tbl.Shared,
				}
			}
		}
		var ops []catalog.PendingDDL
		for _, op := range tbl.PendingDDL {
			if op != nil && op.DDLHeader().Stage == catalog.StageWriteOnly {
				ops = append(ops, op)
			}
		}
		if len(ops) > 0 {
			if _, exists := seenDDL[tbl.ID]; !exists {
				seenDDL[tbl.ID] = PendingDDLCandidate{
					TableID:      tbl.ID,
					HasTenant:    tbl.HasTenant(),
					TenantTypeID: tbl.TenantTypeID(),
					Ops:          ops,
				}
			}
		}
		if tbl.HasTenant() {
			if res, ok := tbl.DMLReservation.Get(); ok {
				out.crossTenant = append(out.crossTenant, CrossTenantDMLCandidate{
					TableID:      tbl.ID,
					TenantTypeID: tbl.TenantTypeID(),
					Reservation:  res,
				})
			}
		}
	}
	for _, c := range seenTTL {
		out.ttl = append(out.ttl, c)
	}
	slices.SortFunc(out.ttl, func(a, b TTLTableCandidate) int { return cmp.Compare(a.TableID, b.TableID) })
	for _, c := range seenDDL {
		out.pendingDDL = append(out.pendingDDL, c)
	}
	slices.SortFunc(out.pendingDDL, func(a, b PendingDDLCandidate) int { return cmp.Compare(a.TableID, b.TableID) })
	return out
}

func assertParity(t *testing.T, label string, proj *Projection, storage snapshots.Storage, owns func(bool) bool) {
	t.Helper()
	want := referenceOracle(t, storage, owns)

	pending, pv, perr := proj.PendingDDLTables(t.Context(), storage)
	if pv != nil {
		if cerr := pv.Close(); cerr != nil {
			t.Fatalf("%s PendingDDLTables view close: %v", label, cerr)
		}
	}
	cross, cv, cerr := proj.CrossTenantDMLTables(t.Context(), storage)
	if cv != nil {
		if clErr := cv.Close(); clErr != nil {
			t.Fatalf("%s CrossTenantDMLTables view close: %v", label, clErr)
		}
	}

	if wantMissing, hasMissing := want.missingErrID.Get(); hasMissing {
		if md, ok := errors.AsType[MissingDescriptor](perr); !ok || md.TableID != wantMissing {
			t.Fatalf("%s PendingDDLTables err = %v, want MissingDescriptor{%d}", label, perr, wantMissing)
		}
		if md, ok := errors.AsType[MissingDescriptor](cerr); !ok || md.TableID != wantMissing {
			t.Fatalf("%s CrossTenantDMLTables err = %v, want MissingDescriptor{%d}", label, cerr, wantMissing)
		}
		return
	}
	if perr != nil {
		t.Fatalf("%s PendingDDLTables err = %v", label, perr)
	}
	if cerr != nil {
		t.Fatalf("%s CrossTenantDMLTables err = %v", label, cerr)
	}
	if !reflect.DeepEqual(pending, want.pendingDDL) {
		t.Fatalf("%s PendingDDLTables mismatch:\ngot:  %+v\nwant: %+v", label, pending, want.pendingDDL)
	}
	if !reflect.DeepEqual(cross, want.crossTenant) {
		t.Fatalf("%s CrossTenantDMLTables mismatch:\ngot:  %+v\nwant: %+v", label, cross, want.crossTenant)
	}

	ttl, terr := proj.ListTTLTables(t.Context(), storage, owns)
	if terr != nil {
		t.Fatalf("%s ListTTLTables err = %v", label, terr)
	}
	if !reflect.DeepEqual(ttl, want.ttl) {
		t.Fatalf("%s ListTTLTables mismatch:\ngot:  %+v\nwant: %+v", label, ttl, want.ttl)
	}
}

func TestTableProjSwapsRenamesDropCreateAndKinds(t *testing.T) {
	sm, _ := newSMStorage(t, "state")
	proj := New()
	ownsAll := func(bool) bool { return true }

	tA := makeTestTable(10, true, false, false, true, false, nil, opt.Some(catalog.DMLSlotReservation{JobID: mustJobID(1), StopSeq: 1}))
	tB := makeTestTable(20, false, true, false, true, false, nil, opt.Some(catalog.DMLSlotReservation{JobID: mustJobID(1), StopSeq: 1}))
	tZ := makeTestTable(30, false, false, true, false, false, nil, opt.None[catalog.DMLSlotReservation]())
	if TableHasTTL(tZ) {
		t.Fatal("non-public column TTL must not satisfy TableHasTTL")
	}

	var initMuts []logentry.Mutation
	initMuts = append(initMuts, putNS(catalog.PublicID, catalog.PublicName)...)
	initMuts = append(initMuts, putTable(catalog.PublicID, "a_tbl", tA)...)
	initMuts = append(initMuts, putTable(catalog.PublicID, "b_tbl", tB)...)
	initMuts = append(initMuts, putTable(catalog.PublicID, "z_tbl", tZ)...)
	sm.apply(t, initMuts...)
	assertParity(t, "initial", proj, sm, ownsAll)

	// Single-LSN 3-way swap: a_tbl -> tmp, b_tbl -> a_tbl, tmp -> b_tbl (net: a_tbl=20, b_tbl=10).
	sm.apply(t,
		putName(catalog.PublicID, "tmp", catalog.KindTable, 10),
		putName(catalog.PublicID, "a_tbl", catalog.KindTable, 20),
		putName(catalog.PublicID, "b_tbl", catalog.KindTable, 10),
		logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "tmp")},
	)
	assertParity(t, "three_way_swap", proj, sm, ownsAll)

	// Rename z_tbl -> a_early and then a_early -> z_late.
	sm.apply(t,
		logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "z_tbl")},
		putName(catalog.PublicID, "a_early", catalog.KindTable, 30),
	)
	assertParity(t, "rename_z_to_a", proj, sm, ownsAll)
	sm.apply(t,
		logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "a_early")},
		putName(catalog.PublicID, "z_late", catalog.KindTable, 30),
	)
	assertParity(t, "rename_a_to_z", proj, sm, ownsAll)

	// Same-LSN DROP TABLE a_tbl; CREATE TABLE a_tbl.
	tANew := makeTestTable(40, true, false, false, true, false, nil, opt.Some(catalog.DMLSlotReservation{JobID: mustJobID(2), StopSeq: 2}))
	var sameDropCreate []logentry.Mutation
	sameDropCreate = append(sameDropCreate, logentry.TableDelete{Key: catalog.DescriptorKey(20)})
	sameDropCreate = append(sameDropCreate, putTable(catalog.PublicID, "a_tbl", tANew)...)
	sm.apply(t, sameDropCreate...)
	assertParity(t, "same_lsn_drop_create_table", proj, sm, ownsAll)

	// Separate-LSN DROP TABLE a_tbl; CREATE TABLE a_tbl.
	sm.apply(t,
		logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "a_tbl")},
		logentry.TableDelete{Key: catalog.DescriptorKey(40)},
	)
	assertParity(t, "separate_drop", proj, sm, ownsAll)
	tANew2 := makeTestTable(50, false, true, false, false, true, nil, opt.None[catalog.DMLSlotReservation]())
	sm.apply(t, putTable(catalog.PublicID, "a_tbl", tANew2)...)
	assertParity(t, "separate_recreate", proj, sm, ownsAll)

	// Same-LSN DROP TABLE a_tbl; CREATE STREAM a_tbl.
	var dropToStream []logentry.Mutation
	dropToStream = append(dropToStream, logentry.TableDelete{Key: catalog.DescriptorKey(50)})
	dropToStream = append(dropToStream, putStream(catalog.PublicID, "a_tbl", 60)...)
	sm.apply(t, dropToStream...)
	assertParity(t, "same_lsn_table_to_stream", proj, sm, ownsAll)

	// Separate-LSN DROP TABLE b_tbl; CREATE STREAM b_tbl.
	sm.apply(t,
		logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "b_tbl")},
		logentry.TableDelete{Key: catalog.DescriptorKey(10)},
	)
	assertParity(t, "separate_drop_b", proj, sm, ownsAll)
	sm.apply(t, putStream(catalog.PublicID, "b_tbl", 70)...)
	assertParity(t, "separate_stream_b", proj, sm, ownsAll)

	// DROP SCHEMA s CASCADE; CREATE SCHEMA s.
	tS := makeTestTable(80, true, false, false, false, false, nil, opt.None[catalog.DMLSlotReservation]())
	var createS []logentry.Mutation
	createS = append(createS, putNS(2, "s")...)
	createS = append(createS, putTable(2, "inside", tS)...)
	sm.apply(t, createS...)
	assertParity(t, "create_schema_s", proj, sm, ownsAll)

	sm.apply(t,
		logentry.TableDelete{Key: catalog.NameKey(2, "inside")},
		logentry.TableDelete{Key: catalog.DescriptorKey(80)},
		logentry.TableDelete{Key: catalog.NameKey(catalog.NoNamespace, "s")},
		logentry.TableDelete{Key: catalog.DescriptorKey(2)},
	)
	assertParity(t, "drop_schema_s", proj, sm, ownsAll)
	tS2 := makeTestTable(90, false, true, false, false, false, nil, opt.None[catalog.DMLSlotReservation]())
	var recreateS []logentry.Mutation
	recreateS = append(recreateS, putNS(3, "s")...)
	recreateS = append(recreateS, putTable(3, "inside", tS2)...)
	sm.apply(t, recreateS...)
	assertParity(t, "recreate_schema_s", proj, sm, ownsAll)
}

func TestTableProjPendingDDLStageTransitionsAndPausedRetention(t *testing.T) {
	sm, _ := newSMStorage(t, "state")
	proj := New()
	ownsAll := func(bool) bool { return true }
	jid := mustJobID(42)

	var initMuts []logentry.Mutation
	initMuts = append(initMuts, putNS(catalog.PublicID, catalog.PublicName)...)
	// StageDeleteOnly must not appear.
	tDel := makeTestTable(10, false, false, false, false, false, []catalog.PendingDDL{
		catalog.PendingAddIndex{
			Header:  catalog.PendingDDLHeader{JobID: jid, Stage: catalog.StageDeleteOnly, StopSeq: 1},
			IndexID: 1,
		},
	}, opt.None[catalog.DMLSlotReservation]())
	initMuts = append(initMuts, putTable(catalog.PublicID, "t", tDel)...)
	sm.apply(t, initMuts...)
	assertParity(t, "delete_only", proj, sm, ownsAll)

	// Transition to StageWriteOnly (unpaused).
	tWO := makeTestTable(10, false, false, false, false, false, []catalog.PendingDDL{
		catalog.PendingAddIndex{
			Header:  catalog.PendingDDLHeader{JobID: jid, Stage: catalog.StageWriteOnly, StopSeq: 2},
			IndexID: 1,
		},
	}, opt.None[catalog.DMLSlotReservation]())
	sm.apply(t, putTable(catalog.PublicID, "t", tWO)...)
	assertParity(t, "write_only", proj, sm, ownsAll)

	// Transition to StageWriteOnly (paused) — must remain retained in summary.
	tPaused := makeTestTable(10, false, false, false, false, false, []catalog.PendingDDL{
		catalog.PendingAddIndex{
			Header:  catalog.PendingDDLHeader{JobID: jid, Stage: catalog.StageWriteOnly, StopSeq: 3, Paused: true},
			IndexID: 1,
		},
	}, opt.None[catalog.DMLSlotReservation]())
	sm.apply(t, putTable(catalog.PublicID, "t", tPaused)...)
	assertParity(t, "write_only_paused", proj, sm, ownsAll)

	// Remove PendingDDL.
	tDone := makeTestTable(10, false, false, false, false, false, nil, opt.None[catalog.DMLSlotReservation]())
	sm.apply(t, putTable(catalog.PublicID, "t", tDone)...)
	assertParity(t, "pending_removed", proj, sm, ownsAll)
}

func TestTableProjNonTableCatalogWritesSkipTableDecode(t *testing.T) {
	sm, _ := newSMStorage(t, "state")
	proj := New()
	ownsAll := func(bool) bool { return true }

	var initMuts []logentry.Mutation
	initMuts = append(initMuts, putNS(catalog.PublicID, catalog.PublicName)...)
	initMuts = append(initMuts, putTable(catalog.PublicID, "t", makeTestTable(10, true, false, false, false, false, nil, opt.None[catalog.DMLSlotReservation]()))...)
	sm.apply(t, initMuts...)
	if _, err := proj.ListTTLTables(t.Context(), sm, ownsAll); err != nil {
		t.Fatal(err)
	}

	// Add a stream (0x08 KindStream + 0x09 KindStream) plus non-0x08/0x09 catalog keys
	// (role, grant, control_state, id_counter).
	cs := &countStorage{Storage: sm}
	var muts []logentry.Mutation
	muts = append(muts, putStream(catalog.PublicID, "st", 20)...)
	muts = append(muts,
		logentry.TablePut{Key: append(keys.Role.Tag(), 1), Value: []byte("role")},
		logentry.TablePut{Key: append(keys.Grant.Tag(), 1), Value: []byte("grant")},
		logentry.TablePut{Key: keyspace.ControlStateKey(), Value: []byte("ctrl")},
		logentry.TablePut{Key: keyspace.IdCounterKey(), Value: []byte{1, 2, 3}},
	)
	sm.apply(t, muts...)

	got, err := proj.ListTTLTables(t.Context(), cs, ownsAll)
	if err != nil {
		t.Fatalf("ListTTLTables: %v", err)
	}
	if len(got) != 1 || got[0].TableID != 10 {
		t.Fatalf("ListTTLTables = %+v, want table 10", got)
	}
	// Only stream 0x08 (20) and stream 0x09 ("st") are fetched; role/grant/control_state/id_counter are skipped.
	if cs.scans != 0 || cs.gets != 2 || cs.descGets != 1 {
		t.Fatalf("counts = (scans=%d gets=%d descGets=%d), want (0, 2, 1)", cs.scans, cs.gets, cs.descGets)
	}
}

func TestTableProjMissingDescriptorOrderAndAtomicStaging(t *testing.T) {
	sm, _ := newSMStorage(t, "state")
	proj := New()
	ownsAll := func(bool) bool { return true }

	var initMuts []logentry.Mutation
	initMuts = append(initMuts, putNS(catalog.PublicID, catalog.PublicName)...)
	initMuts = append(initMuts, putNS(2, "alpha")...)
	initMuts = append(initMuts, putTable(catalog.PublicID, "ok_t", makeTestTable(10, true, false, false, false, false, nil, opt.None[catalog.DMLSlotReservation]()))...)
	sm.apply(t, initMuts...)
	if got, err := proj.ListTTLTables(t.Context(), sm, ownsAll); err != nil || len(got) != 1 {
		t.Fatalf("initial warm = (%+v, %v)", got, err)
	}

	// Failed delta with a corrupt descriptor leaves prior projection intact.
	sm2, _ := newSMStorage(t, "state2")
	proj2 := New()
	var baseMuts []logentry.Mutation
	baseMuts = append(baseMuts, putNS(catalog.PublicID, catalog.PublicName)...)
	baseMuts = append(baseMuts, putTable(catalog.PublicID, "ok_t", makeTestTable(10, true, false, false, false, false, nil, opt.None[catalog.DMLSlotReservation]()))...)
	lsn1 := sm2.apply(t, baseMuts...)
	if got, err := proj2.ListTTLTables(t.Context(), sm2, ownsAll); err != nil || len(got) != 1 {
		t.Fatalf("warm sm2 = (%+v, %v)", got, err)
	}
	v1, err := sm2.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v1.Close() }()

	tNew := makeTestTable(11, true, false, false, false, false, nil, opt.None[catalog.DMLSlotReservation]())
	var badDelta []logentry.Mutation
	badDelta = append(badDelta, putTable(catalog.PublicID, "new_ok", tNew)...)
	badDelta = append(badDelta, logentry.TablePut{Key: catalog.DescriptorKey(99), Value: []byte{0xff}})
	sm2.apply(t, badDelta...)
	if _, err := proj2.ListTTLTables(t.Context(), sm2, ownsAll); err == nil {
		t.Fatal("corrupt delta err = nil, want UnreadableDescriptor")
	} else if _, ok := errors.AsType[UnreadableDescriptor](err); !ok {
		t.Fatalf("corrupt delta err = %v, want UnreadableDescriptor", err)
	}
	// Projection must still be at lsn1 with only table 10 (table 11 from the failed delta must NOT be staged!).
	if at, ok := proj2.state.at.Get(); !ok || at != lsn1 {
		t.Fatalf("proj2.state.at = %v, want %d", proj2.state.at, lsn1)
	}
	if _, has11 := proj2.state.liveTables[11]; has11 {
		t.Fatalf("failed delta partially mutated liveTables with table 11")
	}

	// Multiple missing descriptors: deterministic (schema, name) order, ignoring unreachable deleted namespace 99.
	sm.apply(t,
		putName(99, "aaa_ignored", catalog.KindTable, 900),
		putName(catalog.PublicID, "z_miss", catalog.KindTable, 901),
		putName(catalog.PublicID, "a_miss", catalog.KindTable, 902),
		putName(2, "b_miss", catalog.KindTable, 903),
		putName(2, "a_miss", catalog.KindTable, 904),
	)
	assertParity(t, "multiple_missing", proj, sm, ownsAll)
}

func TestTableProjInstallSnapshotAndRingOverflowFallback(t *testing.T) {
	ownsAll := func(bool) bool { return true }

	t.Run("install_snapshot_fallback", func(t *testing.T) {
		src, srcM := newSMStorage(t, "src")
		dst, dstM := newSMStorage(t, "dst")
		proj := New()

		var base []logentry.Mutation
		base = append(base, putNS(catalog.PublicID, catalog.PublicName)...)
		base = append(base, putTable(catalog.PublicID, "t1", makeTestTable(10, true, false, false, false, false, nil, opt.None[catalog.DMLSlotReservation]()))...)
		dst.apply(t, base...)
		if got, err := proj.ListTTLTables(t.Context(), dst, ownsAll); err != nil || len(got) != 1 {
			t.Fatalf("warm dst = (%+v, %v)", got, err)
		}

		var srcMuts []logentry.Mutation
		srcMuts = append(srcMuts, putNS(catalog.PublicID, catalog.PublicName)...)
		srcMuts = append(srcMuts, putTable(catalog.PublicID, "t1", makeTestTable(10, true, false, false, false, false, nil, opt.None[catalog.DMLSlotReservation]()))...)
		src.apply(t, srcMuts...)
		src.apply(t, putTable(catalog.PublicID, "t2", makeTestTable(20, true, false, false, false, false, nil, opt.None[catalog.DMLSlotReservation]()))...)
		snap, err := srcM.TakeSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = snap.Close() })
		if err := dstM.InstallSnapshot(snap); err != nil {
			t.Fatal(err)
		}

		cs := &countStorage{Storage: dst}
		got, err := proj.ListTTLTables(t.Context(), cs, ownsAll)
		if err != nil || len(got) != 2 {
			t.Fatalf("after InstallSnapshot = (%+v, %v), want 2 tables", got, err)
		}
		if cs.scans == 0 {
			t.Fatalf("expected cold rebuild scan after InstallSnapshot, got 0 scan rows")
		}
		assertParity(t, "after_install_snapshot", proj, dst, ownsAll)
	})

	t.Run("ring_overflow_fallback", func(t *testing.T) {
		sm, _ := newSMStorage(t, "overflow")
		proj := New()
		var base []logentry.Mutation
		base = append(base, putNS(catalog.PublicID, catalog.PublicName)...)
		base = append(base, putTable(catalog.PublicID, "t1", makeTestTable(10, true, false, false, false, false, nil, opt.None[catalog.DMLSlotReservation]()))...)
		sm.apply(t, base...)
		if got, err := proj.ListTTLTables(t.Context(), sm, ownsAll); err != nil || len(got) != 1 {
			t.Fatalf("warm overflow = (%+v, %v)", got, err)
		}

		// Overflow the 4,096-entry catalog change ring with > 4,096 mutations across entries.
		muts := make([]logentry.Mutation, 0, 4100)
		for i := range 4100 {
			muts = append(muts, logentry.TablePut{Key: append(keys.Role.Tag(), byte(i>>8), byte(i)), Value: []byte{1}})
		}
		sm.apply(t, muts...)

		cs := &countStorage{Storage: sm}
		got, err := proj.ListTTLTables(t.Context(), cs, ownsAll)
		if err != nil || len(got) != 1 {
			t.Fatalf("after overflow = (%+v, %v), want 1 table", got, err)
		}
		if cs.scans == 0 {
			t.Fatalf("expected cold rebuild scan after ring overflow, got 0 scan rows")
		}
		assertParity(t, "after_ring_overflow", proj, sm, ownsAll)
	})
}

func TestTableProjParseNameLeakAndStagedSchemaOverlay(t *testing.T) {
	sm, _ := newSMStorage(t, "state")
	proj := New()
	ownsAll := func(bool) bool { return true }
	var base []logentry.Mutation
	base = append(base, putNS(catalog.PublicID, catalog.PublicName)...)
	sm.apply(t, base...)
	if _, err := proj.ListTTLTables(t.Context(), sm, ownsAll); err != nil {
		t.Fatal(err)
	}

	// Brand-new schema "brandnew" and corrupt object name target in the SAME delta:
	// place the corrupt object 0x09 key before putNS so applyDeltaLocked must sort
	// nsID == 0 ahead of nsID > 0 to report Schema == "brandnew" and Object == "corrupt_obj".
	var muts []logentry.Mutation
	muts = append(muts, logentry.TablePut{Key: catalog.NameKey(2, "corrupt_obj"), Value: []byte{0xff}})
	muts = append(muts, putNS(2, "brandnew")...)
	sm.apply(t, muts...)
	_, _, err := proj.PendingDDLTables(t.Context(), sm)
	un, ok := errors.AsType[UnreadableName](err)
	if !ok {
		t.Fatalf("err = %T (%v), want UnreadableName", err, err)
	}
	if un.NamespaceID != opt.Some(ids.ObjectID(2)) ||
		un.Schema != opt.Some(mustValidName(t, "schema", "brandnew")) ||
		un.Object != opt.Some(mustValidName(t, "object", "corrupt_obj")) {
		t.Fatalf("UnreadableName = %+v, want ns=2 schema=brandnew object=corrupt_obj", un)
	}

	// Invalid object name passing DecodeNameTarget: only NamespaceID is set and no raw bytes leak.
	sm2, _ := newSMStorage(t, "state2")
	proj2 := New()
	var base2 []logentry.Mutation
	base2 = append(base2, putNS(catalog.PublicID, catalog.PublicName)...)
	sm2.apply(t, base2...)
	const bad = "UPPER_SECRET_XYZ!"
	sm2.apply(t, putName(catalog.PublicID, bad, catalog.KindTable, 123))
	_, _, err = proj2.PendingDDLTables(t.Context(), sm2)
	un2, ok := errors.AsType[UnreadableName](err)
	if !ok {
		t.Fatalf("err = %T (%v), want UnreadableName", err, err)
	}
	if un2.NamespaceID != opt.Some(catalog.PublicID) || un2.Schema.IsSome() || un2.Object.IsSome() {
		t.Fatalf("UnreadableName = %+v, want only NamespaceID set", un2)
	}
	if strings.Contains(un2.Error(), bad) || strings.Contains(un2.Unwrap().Error(), bad) || strings.Contains(un2.Unwrap().Error(), "UPPER") {
		t.Fatalf("ParseName error leaked raw name: err=%q cause=%q", un2.Error(), un2.Unwrap().Error())
	}
}

func TestTableProjSemCancelWhileBlocked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sm, _ := newSMStorage(t, "sem")
		proj := New()
		ownsAll := func(bool) bool { return true }
		var base []logentry.Mutation
		base = append(base, putNS(catalog.PublicID, catalog.PublicName)...)
		sm.apply(t, base...)

		entered := make(chan struct{})
		release := make(chan struct{})
		blocking := &countStorage{
			Storage: sm,
			onScan: func() {
				select {
				case <-entered:
				default:
					close(entered)
					<-release
				}
			},
		}

		firstDone := make(chan error, 1)
		go func() {
			_, err := proj.ListTTLTables(t.Context(), blocking, ownsAll)
			firstDone <- err
		}()
		<-entered

		ctx, cancel := context.WithCancel(t.Context())
		secondDone := make(chan error, 1)
		go func() {
			_, err := proj.ListTTLTables(ctx, sm, ownsAll)
			secondDone <- err
		}()
		synctest.Wait()
		cancel()
		if err := <-secondDone; !errors.Is(err, context.Canceled) {
			t.Fatalf("blocked waiter err = %v, want context.Canceled", err)
		}
		close(release)
		if err := <-firstDone; err != nil {
			t.Fatalf("first caller err = %v", err)
		}
	})
}

func TestTableProjRandomizedDDLParity50Seeds(t *testing.T) {
	ownsAll := func(bool) bool { return true }
	for seed := uint64(1); seed <= 50; seed++ {
		rng := rand.New(rand.NewPCG(seed, seed*17+3))
		sm, _ := newSMStorage(t, fmt.Sprintf("seed-%d", seed))
		proj := New()

		nextID := ids.ObjectID(10)
		nextJob := uint64(1)
		schemas := map[ids.ObjectID]string{catalog.PublicID: catalog.PublicName}
		type objRec struct {
			id      ids.ObjectID
			nsID    ids.ObjectID
			name    string
			isTable bool
		}
		objects := map[string]*objRec{} // key: "nsID:name"
		objKey := func(ns ids.ObjectID, name string) string { return fmt.Sprintf("%d:%s", ns, name) }

		var initMuts []logentry.Mutation
		initMuts = append(initMuts, putNS(catalog.PublicID, catalog.PublicName)...)
		sm.apply(t, initMuts...)
		assertParity(t, fmt.Sprintf("seed=%d/init", seed), proj, sm, ownsAll)

		randomTable := func(id ids.ObjectID) *catalog.Table {
			hasTenant := rng.IntN(2) == 0
			hasTTL := rng.IntN(3) == 0
			hasColTTL := rng.IntN(3) == 0
			nonPubColTTL := rng.IntN(4) == 0
			shared := !hasTenant && rng.IntN(3) == 0
			var pending []catalog.PendingDDL
			if rng.IntN(3) == 0 {
				stage := catalog.StageWriteOnly
				if rng.IntN(3) == 0 {
					stage = catalog.StageDeleteOnly
				}
				pending = append(pending, catalog.PendingAddIndex{
					Header:  catalog.PendingDDLHeader{JobID: mustJobID(nextJob), Stage: stage, StopSeq: nextJob, Paused: rng.IntN(2) == 0},
					IndexID: 1,
				})
				nextJob++
			}
			var res opt.Val[catalog.DMLSlotReservation]
			if hasTenant && rng.IntN(2) == 0 {
				// Intentionally reuse low job IDs sometimes to exercise seenJobs tie-breaking!
				jid := mustJobID(uint64(1 + rng.IntN(3)))
				res = opt.Some(catalog.DMLSlotReservation{JobID: jid, StopSeq: nextJob, Paused: rng.IntN(4) == 0})
				nextJob++
			}
			return makeTestTable(id, hasTTL, hasColTTL, nonPubColTTL, hasTenant, shared, pending, res)
		}

		pickSchema := func() (ids.ObjectID, string) {
			idsList := make([]ids.ObjectID, 0, len(schemas))
			for id := range schemas {
				idsList = append(idsList, id)
			}
			slices.Sort(idsList)
			id := idsList[rng.IntN(len(idsList))]
			return id, schemas[id]
		}
		pickObjects := func(tablesOnly bool) []*objRec {
			var list []*objRec
			for _, o := range objects {
				if tablesOnly && !o.isTable {
					continue
				}
				list = append(list, o)
			}
			slices.SortFunc(list, func(a, b *objRec) int {
				if n := cmp.Compare(a.nsID, b.nsID); n != 0 {
					return n
				}
				return cmp.Compare(a.name, b.name)
			})
			return list
		}

		for stepIdx := range 30 {
			op := rng.IntN(8)
			switch op {
			case 0: // CREATE TABLE
				nsID, _ := pickSchema()
				name := fmt.Sprintf("t_%d", rng.IntN(6))
				if _, exists := objects[objKey(nsID, name)]; exists {
					continue
				}
				id := nextID
				nextID++
				tbl := randomTable(id)
				sm.apply(t, putTable(nsID, name, tbl)...)
				objects[objKey(nsID, name)] = &objRec{id: id, nsID: nsID, name: name, isTable: true}
			case 1: // ALTER TABLE
				tables := pickObjects(true)
				if len(tables) == 0 {
					continue
				}
				o := tables[rng.IntN(len(tables))]
				dv, err := catalog.EncodeDescriptor(randomTable(o.id))
				if err != nil {
					t.Fatal(err)
				}
				sm.apply(t, logentry.TablePut{Key: catalog.DescriptorKey(o.id), Value: dv})
			case 2: // RENAME TABLE
				tables := pickObjects(true)
				if len(tables) == 0 {
					continue
				}
				o := tables[rng.IntN(len(tables))]
				newName := fmt.Sprintf("t_%d", rng.IntN(6))
				if _, exists := objects[objKey(o.nsID, newName)]; exists {
					continue
				}
				sm.apply(t,
					logentry.TableDelete{Key: catalog.NameKey(o.nsID, o.name)},
					putName(o.nsID, newName, catalog.KindTable, o.id),
				)
				delete(objects, objKey(o.nsID, o.name))
				o.name = newName
				objects[objKey(o.nsID, newName)] = o
			case 3: // 3-way swap within one schema
				tables := pickObjects(true)
				if len(tables) < 2 {
					continue
				}
				a := tables[rng.IntN(len(tables))]
				var b *objRec
				for _, cand := range tables {
					if cand.nsID == a.nsID && cand.id != a.id {
						b = cand
						break
					}
				}
				if b == nil {
					continue
				}
				tmp := "swap_tmp"
				if _, exists := objects[objKey(a.nsID, tmp)]; exists {
					continue
				}
				sm.apply(t,
					putName(a.nsID, tmp, catalog.KindTable, a.id),
					putName(a.nsID, a.name, catalog.KindTable, b.id),
					putName(a.nsID, b.name, catalog.KindTable, a.id),
					logentry.TableDelete{Key: catalog.NameKey(a.nsID, tmp)},
				)
				a.id, b.id = b.id, a.id
			case 4: // DROP TABLE (sometimes recreated immediately as TABLE or STREAM)
				tables := pickObjects(true)
				if len(tables) == 0 {
					continue
				}
				o := tables[rng.IntN(len(tables))]
				var muts []logentry.Mutation
				muts = append(muts, logentry.TableDelete{Key: catalog.DescriptorKey(o.id)})
				switch rng.IntN(3) {
				case 0:
					muts = append(muts, logentry.TableDelete{Key: catalog.NameKey(o.nsID, o.name)})
					delete(objects, objKey(o.nsID, o.name))
				case 1:
					id := nextID
					nextID++
					muts = append(muts, putTable(o.nsID, o.name, randomTable(id))...)
					o.id = id
				case 2:
					id := nextID
					nextID++
					muts = append(muts, putStream(o.nsID, o.name, id)...)
					o.id = id
					o.isTable = false
				}
				sm.apply(t, muts...)
			case 5: // CREATE STREAM
				nsID, _ := pickSchema()
				name := fmt.Sprintf("t_%d", rng.IntN(6))
				if _, exists := objects[objKey(nsID, name)]; exists {
					continue
				}
				id := nextID
				nextID++
				sm.apply(t, putStream(nsID, name, id)...)
				objects[objKey(nsID, name)] = &objRec{id: id, nsID: nsID, name: name, isTable: false}
			case 6: // CREATE SCHEMA
				name := fmt.Sprintf("s_%d", rng.IntN(3))
				exists := false
				for _, s := range schemas {
					if s == name {
						exists = true
						break
					}
				}
				if exists {
					continue
				}
				id := nextID
				nextID++
				sm.apply(t, putNS(id, name)...)
				schemas[id] = name
			case 7: // DROP SCHEMA CASCADE (non-public)
				nsID, name := pickSchema()
				if nsID == catalog.PublicID {
					continue
				}
				var muts []logentry.Mutation
				for k, o := range objects {
					if o.nsID == nsID {
						muts = append(muts,
							logentry.TableDelete{Key: catalog.NameKey(nsID, o.name)},
							logentry.TableDelete{Key: catalog.DescriptorKey(o.id)},
						)
						delete(objects, k)
					}
				}
				muts = append(muts,
					logentry.TableDelete{Key: catalog.NameKey(catalog.NoNamespace, name)},
					logentry.TableDelete{Key: catalog.DescriptorKey(nsID)},
				)
				delete(schemas, nsID)
				sm.apply(t, muts...)
			}
			assertParity(t, fmt.Sprintf("seed=%d/step=%d/op=%d", seed, stepIdx, op), proj, sm, ownsAll)
		}
	}
}

type trackedStorage struct {
	snapshots.Storage
	opened, closed int
	viewErr        error
	closeErr       error
}

type trackedView struct {
	snapshots.View
	s *trackedStorage
}

func (s *trackedStorage) View() (snapshots.View, error) {
	if s.viewErr != nil {
		return nil, s.viewErr
	}
	v, err := s.Storage.View()
	if err != nil {
		return nil, err
	}
	s.opened++
	return trackedView{View: v, s: s}, nil
}

func (v trackedView) Close() error {
	v.s.closed++
	return errors.Join(v.View.Close(), v.s.closeErr)
}

func projListCalls(p *Projection, s snapshots.Storage) map[string]func(context.Context) error {
	return map[string]func(context.Context) error{
		"ttl": func(ctx context.Context) error {
			_, err := p.ListTTLTables(ctx, s, func(bool) bool { return true })
			return err
		},
		"ddl": func(ctx context.Context) error {
			_, v, err := p.PendingDDLTables(ctx, s)
			if v != nil {
				err = errors.Join(err, v.Close())
			}
			return err
		},
		"dml": func(ctx context.Context) error {
			_, v, err := p.CrossTenantDMLTables(ctx, s)
			if v != nil {
				err = errors.Join(err, v.Close())
			}
			return err
		},
	}
}

func TestTableProjViewClosedOnEveryErrorPath(t *testing.T) {
	for _, name := range []string{"ttl", "ddl", "dml"} {
		for _, bad := range []string{"missing", "corrupt"} {
			t.Run(name+"/"+bad, func(t *testing.T) {
				sm, _ := newSMStorage(t, "s")
				sm.apply(t, putNS(catalog.PublicID, catalog.PublicName)...)
				if bad == "missing" {
					sm.apply(t, putName(catalog.PublicID, "gone", catalog.KindTable, 77))
				} else {
					sm.apply(t, logentry.TablePut{Key: catalog.DescriptorKey(77), Value: []byte{0xff}})
				}
				ts := &trackedStorage{Storage: sm}
				err := projListCalls(New(), ts)[name](t.Context())
				if (err == nil) != (name == "ttl" && bad == "missing") {
					t.Fatalf("err = %v", err)
				}
				if ts.opened != 1 || ts.closed != 1 {
					t.Fatalf("opened=%d closed=%d, want 1 and 1", ts.opened, ts.closed)
				}
			})
		}
	}
}

func TestTableProjWaiterHoldsNoView(t *testing.T) {
	for _, name := range []string{"ttl", "ddl", "dml"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sm, _ := newSMStorage(t, "s")
				ts := &trackedStorage{Storage: sm}
				p := New()
				p.sem <- struct{}{}
				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan error, 1)
				go func() { done <- projListCalls(p, ts)[name](ctx) }()
				synctest.Wait()
				held := ts.opened - ts.closed
				cancel()
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Errorf("err = %v", err)
				}
				if held != 0 {
					t.Errorf("waiter on sem holds %d views, want 0", held)
				}
			})
		})
	}
}

func TestTableProjStoppedStorageReleasesSem(t *testing.T) {
	for _, name := range []string{"ttl", "ddl", "dml"} {
		t.Run(name, func(t *testing.T) {
			p := New()
			ts := &trackedStorage{viewErr: errors.New("stopped")}
			err := projListCalls(p, ts)[name](t.Context())
			if _, isRead := errors.AsType[ReadError](err); err == nil || isRead || err.Error() != snapshots.StateStopped().Error() {
				t.Errorf("err = %v, want StateStopped", err)
			}
			if len(p.sem) != 0 {
				t.Error("sem stays taken after a failed View")
			}
		})
	}
}

func TestTableProjTTLCloseError(t *testing.T) {
	sm, _ := newSMStorage(t, "s")
	boom := errors.New("close boom")
	ts := &trackedStorage{Storage: sm, closeErr: boom}
	if err := projListCalls(New(), ts)["ttl"](t.Context()); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want close error", err)
	}
}

func TestTableProjNonTableBodyIsNotDecoded(t *testing.T) {
	for _, warm := range []bool{false, true} {
		name := "cold_rebuild"
		if warm {
			name = "incremental_delta"
		}
		t.Run(name, func(t *testing.T) {
			sm, _ := newSMStorage(t, "s")
			sm.apply(t, putNS(catalog.PublicID, catalog.PublicName)...)
			p := New()
			if warm {
				if err := projListCalls(p, sm)["ddl"](t.Context()); err != nil {
					t.Fatalf("warm: %v", err)
				}
			}
			muts := putStream(catalog.PublicID, "st", 20)
			good := muts[1].(logentry.TablePut).Value
			// Keep the KindStream outer field tag and make its inner body undecodable.
			bad := []byte{good[0], 0x01, 0xff}
			if k, err := catalog.PeekDescriptorKind(bad); err != nil || k != catalog.KindStream {
				t.Fatalf("PeekDescriptorKind = (%v, %v), want (KindStream, nil)", k, err)
			}
			if _, err := catalog.DecodeDescriptor(20, bad); err == nil {
				t.Fatal("DecodeDescriptor succeeded on malformed KindStream body")
			}
			sm.apply(t, muts[0], logentry.TablePut{Key: catalog.DescriptorKey(20), Value: bad})
			if err := projListCalls(p, sm)["ddl"](t.Context()); err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
		})
	}
}

func TestTableProjKindTableDecodeDescriptorError(t *testing.T) {
	for _, warm := range []bool{false, true} {
		name := "cold_rebuild"
		if warm {
			name = "incremental_delta"
		}
		t.Run(name, func(t *testing.T) {
			sm, _ := newSMStorage(t, "s")
			sm.apply(t, putNS(catalog.PublicID, catalog.PublicName)...)
			p := New()
			if warm {
				if err := projListCalls(p, sm)["ddl"](t.Context()); err != nil {
					t.Fatalf("warm: %v", err)
				}
			}
			tbl := makeTestTable(21, false, false, false, false, false, nil, opt.None[catalog.DMLSlotReservation]())
			muts := putTable(catalog.PublicID, "bad_inner", tbl)
			good := muts[1].(logentry.TablePut).Value
			bad := []byte{good[0], 0x01, 0xff}
			if k, err := catalog.PeekDescriptorKind(bad); err != nil || k != catalog.KindTable {
				t.Fatalf("PeekDescriptorKind = (%v, %v), want (KindTable, nil)", k, err)
			}
			if _, err := catalog.DecodeDescriptor(21, bad); err == nil {
				t.Fatal("DecodeDescriptor succeeded on malformed KindTable body")
			}
			sm.apply(t, muts[0], logentry.TablePut{Key: catalog.DescriptorKey(21), Value: bad})
			err := projListCalls(p, sm)["ddl"](t.Context())
			ud, ok := errors.AsType[UnreadableDescriptor](err)
			if !ok || ud.TableID != opt.Some(ids.ObjectID(21)) {
				t.Fatalf("err = %T (%v), want UnreadableDescriptor for table 21", err, err)
			}
		})
	}
}

func TestTableProjCancelInsideDescriptorScan(t *testing.T) {
	sm, _ := newSMStorage(t, "s")
	sm.apply(t, putNS(catalog.PublicID, catalog.PublicName)...)
	for i := range 3 {
		tbl := makeTestTable(ids.ObjectID(10+i), true, false, false, false, false, nil, opt.None[catalog.DMLSlotReservation]())
		sm.apply(t, putTable(catalog.PublicID, string(rune('a'+i)), tbl)...)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	rows := 0
	cs := &countStorage{Storage: sm, onScan: func() {
		if rows++; rows == 5 { // 4 name rows, then the first descriptor row
			cancel()
		}
	}}
	err := projListCalls(New(), cs)["ttl"](ctx)
	if !errors.Is(err, context.Canceled) || rows != 5 {
		t.Fatalf("rows=%d err=%v, want 5 and context.Canceled", rows, err)
	}
}

func TestTableProjDeltaDeduplicatesRepeatedKeys(t *testing.T) {
	sm, _ := newSMStorage(t, "dedup")
	proj := New()
	ownsAll := func(bool) bool { return true }
	tbl := makeTestTable(10, true, false, false, false, false, nil, opt.None[catalog.DMLSlotReservation]())
	var base []logentry.Mutation
	base = append(base, putNS(catalog.PublicID, catalog.PublicName)...)
	base = append(base, putTable(catalog.PublicID, "t", tbl)...)
	sm.apply(t, base...)
	if got, err := proj.ListTTLTables(t.Context(), sm, ownsAll); err != nil || len(got) != 1 {
		t.Fatalf("warm = (%+v, %v), want 1 table", got, err)
	}

	// Mutate the same 0x08 and 0x09 keys across two LSNs before refreshing.
	sm.apply(t, putTable(catalog.PublicID, "t", tbl)...)
	sm.apply(t, putTable(catalog.PublicID, "t", tbl)...)

	cs := &countStorage{Storage: sm}
	got, err := proj.ListTTLTables(t.Context(), cs, ownsAll)
	if err != nil || len(got) != 1 || got[0].TableID != 10 {
		t.Fatalf("ListTTLTables = (%+v, %v), want table 10", got, err)
	}
	if cs.scans != 0 || cs.gets != 2 || cs.descGets != 1 {
		t.Fatalf("counts = (scans=%d gets=%d descGets=%d), want (0, 2, 1)", cs.scans, cs.gets, cs.descGets)
	}
}

func TestTableProjMultiNamedAndUnnamedLiveTables(t *testing.T) {
	ownsAll := func(bool) bool { return true }

	t.Run("multi_named_earliest_binding_and_delete", func(t *testing.T) {
		sm, _ := newSMStorage(t, "multiname")
		proj := New()
		res := opt.Some(catalog.DMLSlotReservation{JobID: mustJobID(7), StopSeq: 1})
		tbl := makeTestTable(10, true, false, false, true, false, nil, res)
		var initMuts []logentry.Mutation
		initMuts = append(initMuts, putNS(2, "alpha")...)
		initMuts = append(initMuts, putNS(3, "zebra")...)
		initMuts = append(initMuts, putTable(3, "aaa", tbl)...)
		initMuts = append(initMuts, putName(2, "zzz", catalog.KindTable, 10))
		sm.apply(t, initMuts...)

		got, err := proj.ListTTLTables(t.Context(), sm, ownsAll)
		if err != nil || len(got) != 1 || got[0].SchemaName != "alpha" || got[0].TableName != "zzz" {
			t.Fatalf("cross-schema earliest = (%+v, %v), want alpha.zzz", got, err)
		}
		assertParity(t, "cross_schema_earliest", proj, sm, ownsAll)

		// Add an earlier name inside alpha.
		sm.apply(t, putName(2, "aaa", catalog.KindTable, 10))
		got, err = proj.ListTTLTables(t.Context(), sm, ownsAll)
		if err != nil || len(got) != 1 || got[0].SchemaName != "alpha" || got[0].TableName != "aaa" {
			t.Fatalf("same-schema earliest = (%+v, %v), want alpha.aaa", got, err)
		}
		assertParity(t, "same_schema_earliest", proj, sm, ownsAll)

		// Delete alpha.aaa; earliest must fall back to alpha.zzz.
		sm.apply(t, logentry.TableDelete{Key: catalog.NameKey(2, "aaa")})
		got, err = proj.ListTTLTables(t.Context(), sm, ownsAll)
		if err != nil || len(got) != 1 || got[0].SchemaName != "alpha" || got[0].TableName != "zzz" {
			t.Fatalf("after deleting alpha.aaa = (%+v, %v), want alpha.zzz", got, err)
		}
		assertParity(t, "after_delete_alpha_aaa", proj, sm, ownsAll)

		// Delete alpha.zzz; earliest must fall back to zebra.aaa.
		sm.apply(t, logentry.TableDelete{Key: catalog.NameKey(2, "zzz")})
		got, err = proj.ListTTLTables(t.Context(), sm, ownsAll)
		if err != nil || len(got) != 1 || got[0].SchemaName != "zebra" || got[0].TableName != "aaa" {
			t.Fatalf("after deleting alpha.zzz = (%+v, %v), want zebra.aaa", got, err)
		}
		assertParity(t, "after_delete_alpha_zzz", proj, sm, ownsAll)
	})

	t.Run("unnamed_and_dropped_namespace_live_tables_skipped", func(t *testing.T) {
		sm, _ := newSMStorage(t, "unnamed")
		proj := New()
		pending := func(jid uint64) []catalog.PendingDDL {
			return []catalog.PendingDDL{
				catalog.PendingAddIndex{
					Header:  catalog.PendingDDLHeader{JobID: mustJobID(jid), Stage: catalog.StageWriteOnly, StopSeq: 1},
					IndexID: 1,
				},
			}
		}
		tUnnamed := makeTestTable(50, true, false, false, true, false, pending(50), opt.Some(catalog.DMLSlotReservation{JobID: mustJobID(51), StopSeq: 1}))
		tOrphanNS := makeTestTable(51, true, false, false, true, false, pending(52), opt.Some(catalog.DMLSlotReservation{JobID: mustJobID(53), StopSeq: 1}))
		dv50, err := catalog.EncodeDescriptor(tUnnamed)
		if err != nil {
			t.Fatal(err)
		}
		dv51, err := catalog.EncodeDescriptor(tOrphanNS)
		if err != nil {
			t.Fatal(err)
		}
		var muts []logentry.Mutation
		muts = append(muts, putNS(catalog.PublicID, catalog.PublicName)...)
		muts = append(muts,
			logentry.TablePut{Key: catalog.DescriptorKey(50), Value: dv50},
			logentry.TablePut{Key: catalog.DescriptorKey(51), Value: dv51},
			putName(99, "under_dropped_ns", catalog.KindTable, 51),
		)
		sm.apply(t, muts...)

		ttl, err := proj.ListTTLTables(t.Context(), sm, ownsAll)
		if err != nil || len(ttl) != 0 {
			t.Fatalf("ListTTLTables = (%+v, %v), want empty", ttl, err)
		}
		ddl, dv, err := proj.PendingDDLTables(t.Context(), sm)
		if dv != nil {
			_ = dv.Close()
		}
		if err != nil || len(ddl) != 0 {
			t.Fatalf("PendingDDLTables = (%+v, %v), want empty", ddl, err)
		}
		dml, cv, err := proj.CrossTenantDMLTables(t.Context(), sm)
		if cv != nil {
			_ = cv.Close()
		}
		if err != nil || len(dml) != 0 {
			t.Fatalf("CrossTenantDMLTables = (%+v, %v), want empty", dml, err)
		}
		assertParity(t, "unnamed_and_dropped_ns", proj, sm, ownsAll)
	})
}
