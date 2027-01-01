package rowwrite

import (
	"bytes"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type recordedRead struct {
	src catalog.ReadSource
	key []byte
}

// linkProbeTxn is a TableWriter that tracks Lookup vs Get calls by key kind,
// tracks row_cell reads, tracks recorded read keys/sources, and records
// Delete keys without suppressing deletes when a key is absent.
type linkProbeTxn struct {
	*memTxn
	watchTable      catalog.ObjectID
	tableRowLookups uint64
	tableRowGets    uint64
	cellReads       uint64
	recordedReads   []recordedRead
	deletedKeys     [][]byte
}

func newLinkProbeTxn(watchTable catalog.ObjectID) *linkProbeTxn {
	return &linkProbeTxn{memTxn: &memTxn{keys: map[string][]byte{}}, watchTable: watchTable}
}

func (m *linkProbeTxn) isWatchedTableRow(key []byte) bool {
	if m.watchTable == 0 {
		return true
	}
	return bytes.HasPrefix(key, tablekey.TableRowGroupSpan(m.watchTable).Start)
}

func (m *linkProbeTxn) resetCounters() {
	m.tableRowLookups = 0
	m.tableRowGets = 0
	m.cellReads = 0
	m.recordedReads = nil
	m.deletedKeys = nil
}

func (m *linkProbeTxn) countKeyRead(key []byte, isLookup bool) {
	kind, _, _ := keyspace.GroupID(key)
	if kind == keys.TableRow {
		if !m.isWatchedTableRow(key) {
			return
		}
		if isLookup {
			m.tableRowLookups++
		} else {
			m.tableRowGets++
		}
		return
	}
	if kind == keys.RowCell {
		m.cellReads++
	}
}

func (m *linkProbeTxn) Lookup(key []byte) ([]byte, bool, error) {
	m.countKeyRead(key, true)
	v, ok := m.keys[string(key)]
	return bytes.Clone(v), ok, nil
}

func (m *linkProbeTxn) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	m.countKeyRead(key, false)
	if m.isWatchedTableRow(key) || func() bool { k, _, _ := keyspace.GroupID(key); return k != keys.TableRow }() {
		m.recordedReads = append(m.recordedReads, recordedRead{src: src, key: bytes.Clone(key)})
	}
	v, ok := m.keys[string(key)]
	return bytes.Clone(v), ok, nil
}

func (m *linkProbeTxn) RecordReadKey(src catalog.ReadSource, key []byte) error {
	m.recordedReads = append(m.recordedReads, recordedRead{src: src, key: bytes.Clone(key)})
	return nil
}

func (m *linkProbeTxn) Delete(key []byte) error {
	m.deletedKeys = append(m.deletedKeys, bytes.Clone(key))
	return m.memTxn.Delete(key)
}

func (m *linkProbeTxn) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	m.recordedReads = append(m.recordedReads, recordedRead{src: src, key: bytes.Clone(lower)})
	return m.memTxn.Scan(src, lower, upper, fn)
}

func (m *linkProbeTxn) deleted(key []byte) bool {
	for _, k := range m.deletedKeys {
		if bytes.Equal(k, key) {
			return true
		}
	}
	return false
}

type cellReadCounter struct {
	tx    *linkProbeTxn
	reads uint64
}

func (c *cellReadCounter) Lookup(key []byte) ([]byte, bool, error) {
	if kind, _, _ := keyspace.GroupID(key); kind == keys.RowCell {
		c.reads++
	}
	return c.tx.Lookup(key)
}

func makePKLinkPair(t *testing.T, parentID, childID catalog.ObjectID, shared, parentIndexed, withTenant bool) (codec.Table, codec.Table) {
	t.Helper()
	pDef := catalog.NewTable(parentID)
	pDef.Shared = shared
	if withTenant {
		tid, err := pDef.AddColumn("tn", typestest.Tenant(stringType))
		if err != nil {
			t.Fatal(err)
		}
		pDef.TenantColumn = tid
		pDef.TenantType = typestest.TenantTypeID
	}
	pPK, err := pDef.AddColumn("id", int64Type)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pDef.AddColumn("payload", types.Of(types.Bytes)); err != nil {
		t.Fatal(err)
	}
	if _, err := pDef.AddColumn("note", stringType); err != nil {
		t.Fatal(err)
	}
	if err := pDef.SetPrimaryKey("p_pk", []catalog.ColumnID{pPK}); err != nil {
		t.Fatal(err)
	}
	if parentIndexed {
		noteCol, _ := pDef.ColumnIndexByName("note")
		if _, err := pDef.AddIndex(pDef.Columns[noteCol].ID); err != nil {
			t.Fatal(err)
		}
	}

	cDef := catalog.NewTable(childID)
	cDef.Shared = shared
	if withTenant {
		tid, err := cDef.AddColumn("tn", typestest.Tenant(stringType))
		if err != nil {
			t.Fatal(err)
		}
		cDef.TenantColumn = tid
		cDef.TenantType = typestest.TenantTypeID
	}
	cPK, err := cDef.AddColumn("id", int64Type)
	if err != nil {
		t.Fatal(err)
	}
	cParentCol, err := cDef.AddColumn("parent_id", int64Type)
	if err != nil {
		t.Fatal(err)
	}
	if err := cDef.SetPrimaryKey("c_pk", []catalog.ColumnID{cPK}); err != nil {
		t.Fatal(err)
	}
	if _, err := cDef.AddIndex(cParentCol); err != nil {
		t.Fatal(err)
	}
	if _, err := cDef.AddLink(catalog.Link{
		Name:         "parent_link",
		Columns:      []catalog.ColumnID{cParentCol},
		TargetTable:  parentID,
		TargetSchema: "public",
		TargetName:   "parents",
		Enforced:     true,
	}); err != nil {
		t.Fatal(err)
	}
	cParentPos, _ := cDef.ColumnIndex(cParentCol)
	pDef.AddIncomingTableLink(catalog.IncomingTableLink{
		ChildKind: catalog.KindTable,
		Table:     childID,
		Link:      cDef.Links[0].ID,
		TableName: "public.children",
		LinkName:  "parent_link",
		Enforced:  true,
		Stage:     catalog.StagePublic,
	})
	pName := identOf("public", "parents")
	cName := identOf("public", "children")
	parent := codec.Prepare(catalog.TableRef{
		Def:       pDef,
		Name:      "public.parents",
		NameIdent: pName,
		Links: &catalog.Links{
			TableIncoming: []catalog.TableIncoming{{
				Def:       cDef,
				Name:      "public.children",
				NameIdent: cName,
				Link:      cDef.Links[0],
				Columns:   []int{int(cParentPos)},
				Key:       []int{0},
			}},
		},
	})
	child := codec.Prepare(catalog.TableRef{
		Def:       cDef,
		Name:      "public.children",
		NameIdent: cName,
		Links: &catalog.Links{
			TableTargets: []catalog.TableTarget{{
				Def:       pDef,
				Name:      "public.parents",
				NameIdent: pName,
				Link:      cDef.Links[0],
				Columns:   []int{int(cParentPos)},
			}},
		},
	})
	return parent, child
}

func seedParentWithCell(t *testing.T, tx *linkProbeTxn, parent codec.Table, id int64, rowID ids.RowID, payload []byte) (rowKey []byte, storedVal []byte) {
	t.Helper()
	row, err := codec.Encode(parent, []types.Value{
		types.Int64Value(id),
		types.BytesValue(string(payload)),
		types.StringValue("n"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(payload) >= int(codec.CellMinimum) && len(row.Cells()) != 1 {
		t.Fatalf("expected 1 out-of-line row_cell for payload len %d, got %d", len(payload), len(row.Cells()))
	}
	val := row.Value()
	if rowID != 0 {
		val = codec.PrependRowID(val, rowID)
	}
	tx.keys[string(row.Key())] = bytes.Clone(val)
	for _, cell := range row.Cells() {
		ck, err := rowvalue.CellKey(row.Key(), uint32(cell.ColumnID))
		if err != nil {
			t.Fatal(err)
		}
		tx.keys[string(ck)] = bytes.Clone(cell.Payload)
	}
	return bytes.Clone(row.Key()), bytes.Clone(val)
}

func TestWorkEnforcedPKLinkCheckFlatLookup(t *testing.T) {
	parent, child := makePKLinkPair(t, 71, 72, false, false, false)
	payload := bytes.Repeat([]byte("p"), int(codec.CellMinimum)+100)
	sizes := workmeter.Sizes{Small: 10, Large: 200}

	wantMapKey, err := tablekey.RowIdMapKey(parent.Def.ID, keyspace.NoTenant(), ids.RowID(1))
	if err != nil {
		t.Fatal(err)
	}
	buildFixture := func(t *testing.T, n int) (*linkProbeTxn, []byte, []byte, *codec.Row) {
		t.Helper()
		tx := newLinkProbeTxn(parent.Def.ID)
		var p1Key, p1Val []byte
		for i := range n {
			id := int64(i + 1)
			rid := ids.RowID(i + 1)
			rk, rv := seedParentWithCell(t, tx, parent, id, rid, payload)
			if i == 0 {
				p1Key, p1Val = rk, rv
			}
		}
		childRow, err := codec.Encode(child, []types.Value{types.Int64Value(1), types.Int64Value(1)})
		if err != nil {
			t.Fatal(err)
		}
		return tx, p1Key, p1Val, &childRow
	}

	assertReadShape := func(t *testing.T, label string, tx *linkProbeTxn) {
		t.Helper()
		if tx.tableRowGets != 0 {
			t.Fatalf("%s: expected 0 table_row Get calls, got %d", label, tx.tableRowGets)
		}
		if len(tx.recordedReads) != 1 {
			t.Fatalf("%s: recordedReads len = %d, want 1", label, len(tx.recordedReads))
		}
		got := tx.recordedReads[0]
		if !bytes.Equal(got.key, wantMapKey) {
			t.Fatalf("%s: recorded read key = %x, want row_id_map %x", label, got.key, wantMapKey)
		}
		if got.src == nil || got.src.ReadName().KeyType != catalog.KeyTypePrimaryKey {
			t.Fatalf("%s: recorded ReadSource = %+v, want PRIMARY_KEY", label, got.src)
		}
	}

	for _, cache := range []string{"cold", "warm"} {
		for _, mode := range []struct {
			name string
			run  func(tx *linkProbeTxn, acct *account.Statement, childRow *codec.Row) error
		}{
			{
				name: "checkTargetsNow",
				run: func(tx *linkProbeTxn, acct *account.Statement, childRow *codec.Row) error {
					return ApplyRow(tx, acct, &child, "VALUES", Change{New: childRow})
				},
			},
			{
				name: "ChecksFinish",
				run: func(tx *linkProbeTxn, acct *account.Statement, childRow *codec.Row) error {
					var checks Checks
					if err := checks.Apply(tx, acct, &child, "VALUES", Change{New: childRow}); err != nil {
						return err
					}
					return checks.Finish(tx, acct)
				},
			},
		} {
			t.Run(cache+"/"+mode.name, func(t *testing.T) {
				var lastTx *linkProbeTxn
				var lastKey, lastVal []byte
				measure := func(n int) (uint64, uint64) {
					tx, p1Key, p1Val, childRow := buildFixture(t, n)
					if cache == "warm" {
						// Warm the lookup path once before measuring steady-state counts.
						warmAcct := statementAccount(t)
						if err := mode.run(tx, warmAcct, childRow); err != nil {
							t.Fatalf("warmup failed: %v", err)
						}
						child2, err := codec.Encode(child, []types.Value{types.Int64Value(2), types.Int64Value(1)})
						if err != nil {
							t.Fatal(err)
						}
						childRow = &child2
						tx.resetCounters()
					}
					acct := statementAccount(t)
					if err := mode.run(tx, acct, childRow); err != nil {
						t.Fatalf("run failed: %v", err)
					}
					assertReadShape(t, cache+"/"+mode.name, tx)
					wantScan := uint64(rowvalue.CountedSize(p1Key, p1Val))
					if acct.ScannedBytes() != wantScan {
						t.Fatalf("ScannedBytes = %d, want %d", acct.ScannedBytes(), wantScan)
					}
					lastTx, lastKey, lastVal = tx, p1Key, p1Val
					return tx.tableRowLookups, tx.cellReads
				}

				workmeter.Check(t, cache+"/"+mode.name+"/table_row_lookups", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
					lookups, _ := measure(n)
					if lookups != 1 {
						t.Fatalf("table_row lookups for n=%d = %d, want 1", n, lookups)
					}
					return lookups
				})
				workmeter.Check(t, cache+"/"+mode.name+"/row_cell_reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
					_, cells := measure(n)
					if cells != 0 {
						t.Fatalf("row_cell reads for n=%d = %d, want 0", n, cells)
					}
					return cells
				})

				// Positive control: decoding the full parent row must read the out-of-line 0x2c row_cell once.
				cc := &cellReadCounter{tx: lastTx}
				st, err := parent.DecodeStored(lastKey, lastVal)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := st.Row(cc, codec.Every()); err != nil {
					t.Fatal(err)
				}
				if cc.reads != 1 {
					t.Fatalf("positive control full-row decode read %d row_cell entries, want 1", cc.reads)
				}
			})
		}
	}
}

func TestEnforcedPKLinkCheckNarrowingAndFallback(t *testing.T) {
	t.Run("scope_and_row_id_matrix", func(t *testing.T) {
		ten := tenantID(t, "acme")
		ktTen := keyspace.ForTenant(typestest.TenantTypeID, "acme")

		cases := []struct {
			name          string
			shared        bool
			parentIndexed bool
			withTenant    bool
			rowID         ids.RowID
			seedParent    bool
			wantNarrowed  bool
			wantErr       opt.Val[reasons.Error]
		}{
			{"global_with_row_id", false, false, false, 11, true, true, opt.None[reasons.Error]()},
			{"tenant_with_row_id", false, false, true, 12, true, true, opt.None[reasons.Error]()},
			{"shared_indexed_with_row_id", true, true, false, 13, true, true, opt.None[reasons.Error]()},
			{"shared_unindexed_with_residual_row_id", true, false, false, 14, true, false, opt.None[reasons.Error]()},
			{"shared_indexed_unbackfilled_zero_row_id", true, true, false, 0, true, false, opt.None[reasons.Error]()},
			{"missing_parent", false, false, false, 0, false, false, opt.Some(reasons.ReferenceViolation)},
		}
		for _, tc := range cases {
			for _, site := range []string{"checkTargetsNow", "ChecksFinish"} {
				t.Run(tc.name+"/"+site, func(t *testing.T) {
					parent, child := makePKLinkPair(t, 81, 82, tc.shared, tc.parentIndexed, tc.withTenant)
					tx := newLinkProbeTxn(parent.Def.ID)
					var pVals, cVals []types.Value
					kt := keyspace.NoTenant()
					if tc.withTenant {
						kt = ktTen
						tenStr, _ := ten.Get()
						tv := types.StringValue(tenStr)
						pVals = []types.Value{tv, types.Int64Value(1), types.BytesValue("x"), types.StringValue("n")}
						cVals = []types.Value{tv, types.Int64Value(10), types.Int64Value(1)}
					} else {
						pVals = []types.Value{types.Int64Value(1), types.BytesValue("x"), types.StringValue("n")}
						cVals = []types.Value{types.Int64Value(10), types.Int64Value(1)}
					}
					pRow, err := codec.Encode(parent, pVals)
					if err != nil {
						t.Fatal(err)
					}
					pVal := pRow.Value()
					if tc.rowID != 0 {
						pVal = codec.PrependRowID(pVal, tc.rowID)
					}
					if tc.seedParent {
						tx.keys[string(pRow.Key())] = bytes.Clone(pVal)
					}
					cRow, err := codec.Encode(child, cVals)
					if err != nil {
						t.Fatal(err)
					}
					acct := statementAccount(t)
					if site == "checkTargetsNow" {
						err = ApplyRow(tx, acct, &child, "VALUES", Change{New: &cRow})
					} else {
						var checks Checks
						if aerr := checks.Apply(tx, acct, &child, "VALUES", Change{New: &cRow}); aerr != nil {
							t.Fatal(aerr)
						}
						err = checks.Finish(tx, acct)
					}
					if want, hasErr := tc.wantErr.Get(); hasErr {
						wantReason(t, tc.name+"/"+site, err, want)
					} else if err != nil {
						t.Fatalf("unexpected error: %v", err)
					}
					if tx.tableRowGets != 0 || tx.tableRowLookups != 1 {
						t.Fatalf("gets=%d lookups=%d, want gets=0 lookups=1", tx.tableRowGets, tx.tableRowLookups)
					}
					if len(tx.recordedReads) != 1 {
						t.Fatalf("recordedReads len=%d, want 1", len(tx.recordedReads))
					}
					wantKey := pRow.Key()
					if tc.wantNarrowed {
						wantKey, err = tablekey.RowIdMapKey(parent.Def.ID, kt, tc.rowID)
						if err != nil {
							t.Fatal(err)
						}
					}
					if !bytes.Equal(tx.recordedReads[0].key, wantKey) {
						t.Fatalf("recorded key = %x, want %x (narrowed=%v)", tx.recordedReads[0].key, wantKey, tc.wantNarrowed)
					}
					if tx.recordedReads[0].src.ReadName().KeyType != catalog.KeyTypePrimaryKey {
						t.Fatalf("ReadSource KeyType = %q, want PRIMARY_KEY", tx.recordedReads[0].src.ReadName().KeyType)
					}
				})
			}
		}
	})

	t.Run("same_tx_insert_and_delete", func(t *testing.T) {
		parent, child := makePKLinkPair(t, 83, 84, false, false, false)
		tx := newLinkProbeTxn(parent.Def.ID)
		acct := statementAccount(t)
		pRow := encoded(t, parent, []types.Value{types.Int64Value(1), types.BytesValue("x"), types.StringValue("a")})
		if err := Apply(tx, acct, &parent, "VALUES", Change{New: pRow}); err != nil {
			t.Fatal(err)
		}
		tx.resetCounters()
		cRow := encoded(t, child, []types.Value{types.Int64Value(10), types.Int64Value(1)})
		if err := ApplyRow(tx, acct, &child, "VALUES", Change{New: cRow}); err != nil {
			t.Fatal(err)
		}
		wantMap, err := tablekey.RowIdMapKey(parent.Def.ID, keyspace.NoTenant(), ids.RowID(1))
		if err != nil {
			t.Fatal(err)
		}
		if len(tx.recordedReads) == 0 || !bytes.Equal(tx.recordedReads[len(tx.recordedReads)-1].key, wantMap) {
			t.Fatalf("same-tx INSERT parent -> child recorded reads = %+v, want final key %x", tx.recordedReads, wantMap)
		}

		// Delete child and parent in same tx, then insert child -> must fall back to 0x01 and return REFERENCE_VIOLATION.
		cOld := storedRow(t, tx, child, cRow.Values)
		if err := Apply(tx, acct, &child, "VALUES", Change{Old: opt.Some(cOld)}); err != nil {
			t.Fatal(err)
		}
		pOld := storedRow(t, tx, parent, pRow.Values)
		if err := Apply(tx, acct, &parent, "VALUES", Change{Old: opt.Some(pOld)}); err != nil {
			t.Fatal(err)
		}
		tx.resetCounters()
		cRow2 := encoded(t, child, []types.Value{types.Int64Value(11), types.Int64Value(1)})
		err = ApplyRow(tx, acct, &child, "VALUES", Change{New: cRow2})
		wantReason(t, "same-tx DELETE parent -> INSERT child", err, reasons.ReferenceViolation)
		if len(tx.recordedReads) != 1 || !bytes.Equal(tx.recordedReads[0].key, pRow.Key()) {
			t.Fatalf("same-tx DELETE parent -> child recorded reads = %+v, want [%x]", tx.recordedReads, pRow.Key())
		}
	})

	t.Run("probeNewOutgoingLinks_stays_on_table_row", func(t *testing.T) {
		parentDef, childDef := func() (*catalog.Table, *catalog.Table) {
			p, c := linkedPair(t, false)
			return p.Def, c.Def
		}()
		childNoLink := childDef.Clone()
		childNoLink.Links = nil
		childWithLink := childDef.Clone()
		childWithLink.Links[0].Stage = catalog.StageWriteOnly
		childWithLink.PendingDDL = []catalog.PendingDDL{catalog.PendingAddLink{
			Header: catalog.PendingDDLHeader{JobID: testJobID(t, 9), Stage: catalog.StageWriteOnly, StopSeq: 1},
			LinkID: childWithLink.Links[0].ID,
		}}
		pTbl := codec.Prepare(catalog.TableRef{Def: parentDef, Name: "public.parents", NameIdent: identOf("public", "parents")})
		cOld := codec.Prepare(catalog.TableRef{Def: childNoLink, Name: "public.children", NameIdent: identOf("public", "children")})
		cNew := codec.Prepare(catalog.TableRef{Def: childWithLink, Name: "public.children", NameIdent: identOf("public", "children")})
		pRow := encoded(t, pTbl, []types.Value{types.Int64Value(7), types.StringValue("k")})
		cRow := encoded(t, cNew, []types.Value{types.Int64Value(100), types.Int64Value(7), types.Null()})
		cRowVal := codec.PrependRowID(cRow.Value(), ids.RowID(10))

		desc := map[string][]byte{
			string(catalog.DescriptorKey(parentDef.ID)):     encodedDefinition(t, parentDef),
			string(catalog.DescriptorKey(childWithLink.ID)): encodedDefinition(t, childWithLink),
		}
		b := Builder{
			Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil },
			Catalog: catalog.Get(func(key []byte) ([]byte, bool, error) {
				v, ok := desc[string(key)]
				return v, ok, nil
			}),
			Scan: func(_, _ []byte, _ func(key, value []byte) error) error { return nil },
		}
		sOut := newRecordingSink()
		err := b.Rows(&rows{t: &cOld}, childWithLink, []txn.RowChange{{Key: cRow.Key(), Value: cRowVal}}, func(key []byte) ([]byte, bool, error) {
			if bytes.Equal(key, pRow.Key()) {
				return codec.PrependRowID(pRow.Value(), ids.RowID(5)), true, nil
			}
			return nil, false, nil
		}, sOut)
		if err != nil {
			t.Fatalf("Builder.Rows = %v, want nil", err)
		}
		wantPt := commitrequest.Point(pRow.Key())
		if len(sOut.reads) != 1 || !bytes.Equal(sOut.reads[0].Lower, wantPt.Lower) || !bytes.Equal(sOut.reads[0].Upper, wantPt.Upper) {
			t.Fatalf("probeNewOutgoingLinks read = %+v, want point table_row %x", sOut.reads, pRow.Key())
		}
	})

	t.Run("removeRowIDSecondary_deletes_absent_row_id_map", func(t *testing.T) {
		parent, _ := makePKLinkPair(t, 85, 86, true, true, false)
		tx := newLinkProbeTxn(parent.Def.ID)
		pRow := encoded(t, parent, []types.Value{types.Int64Value(1), types.BytesValue("x"), types.StringValue("a")})
		const rid = ids.RowID(42)
		tx.keys[string(pRow.Key())] = codec.PrependRowID(pRow.Value(), rid)
		// Deliberately leave 0x19 row_id_map absent on disk, matching KILL JOB -> re-ADD INDEX pre-backfill state.
		mapKey, err := tablekey.RowIdMapKey(parent.Def.ID, keyspace.NoTenant(), rid)
		if err != nil {
			t.Fatal(err)
		}
		acct := statementAccount(t)
		old := storedRow(t, tx, parent, pRow.Values)
		tx.resetCounters()
		if err := Apply(tx, acct, &parent, "VALUES", Change{Old: opt.Some(old)}); err != nil {
			t.Fatal(err)
		}
		if !tx.deleted(mapKey) {
			t.Fatalf("DELETE on SHARED table with HasRowIDs=true and absent row_id_map did not emit Delete(%x)", mapKey)
		}
	})

	t.Run("unique_link_and_checkTaken_and_pass_error", func(t *testing.T) {
		parent, child := makePKLinkPair(t, 87, 88, false, false, false)
		tx := newLinkProbeTxn(parent.Def.ID)
		pRow := encoded(t, parent, []types.Value{types.Int64Value(1), types.BytesValue("x"), types.StringValue("a")})
		tx.keys[string(pRow.Key())] = codec.PrependRowID(pRow.Value(), ids.RowID(1))
		acct := statementAccount(t)
		old := storedRow(t, tx, parent, pRow.Values)
		var checks Checks
		if err := checks.Apply(tx, acct, &parent, "VALUES", Change{Old: opt.Some(old)}); err != nil {
			t.Fatal(err)
		}
		// Re-insert parent row before Finish so checkTaken executes its self-replacement Get on 0x01 table_row.
		tx.keys[string(pRow.Key())] = codec.PrependRowID(pRow.Value(), ids.RowID(2))
		tx.resetCounters()
		if err := checks.Finish(tx, acct); err != nil {
			t.Fatal(err)
		}
		if tx.tableRowGets != 1 || tx.tableRowLookups != 0 {
			t.Fatalf("checkTaken gets=%d lookups=%d, want gets=1 lookups=0", tx.tableRowGets, tx.tableRowLookups)
		}
		if len(tx.recordedReads) != 1 || !bytes.Equal(tx.recordedReads[0].key, pRow.Key()) {
			t.Fatalf("checkTaken recorded reads = %+v, want [%x]", tx.recordedReads, pRow.Key())
		}

		// Verify ended-tx error propagates through acct.Pass in findTarget.
		endErr := errors.New("the snapshot ended")
		endedAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return endErr }).Statement()
		pkKey := pkTargetKey{rowKey: pRow.Key(), kt: keyspace.NoTenant()}
		var passErr error
		for range 2048 {
			if _, passErr = pkKey.findTarget(tx, endedAcct, &child.Links.TableTargets[0]); passErr != nil {
				break
			}
		}
		if !errors.Is(passErr, endErr) {
			t.Fatalf("findTarget with ended tx = %v, want %v", passErr, endErr)
		}
		// Verify uniqueTargetKey still scans 0x03 unique_entry.
		pDef := parent.Def.Clone()
		uid, err := pDef.AddUnique("note_u", []catalog.ColumnID{3})
		if err != nil {
			t.Fatal(err)
		}
		uParent := codec.Prepare(catalog.TableRef{Def: pDef, Name: "public.parents", NameIdent: identOf("public", "parents")})
		uLink := catalog.Link{Name: "u_link", Columns: []catalog.ColumnID{2}, TargetTable: pDef.ID, TargetUnique: uid, TargetSchema: "public", TargetName: "parents", Enforced: true}
		target := catalog.TableTarget{Def: uParent.Def, Name: "public.parents", NameIdent: identOf("public", "parents"), Link: uLink, Columns: []int{1}}
		tk, err := tableTargetKey(target, tenant.Key{}, []types.Value{types.StringValue("a")})
		if err != nil {
			t.Fatal(err)
		}
		uk, ok := tk.(uniqueTargetKey)
		if !ok {
			t.Fatalf("tableTargetKey for UNIQUE link = %T, want uniqueTargetKey", tk)
		}
		tx.resetCounters()
		found, err := uk.findTarget(tx, statementAccount(t), &target)
		if err != nil || found {
			t.Fatalf("uniqueTargetKey.findTarget = (%v, %v), want (false, nil)", found, err)
		}
		if len(tx.recordedReads) != 1 || !bytes.Equal(tx.recordedReads[0].key, uk.span.Start) {
			t.Fatalf("uniqueTargetKey scanned %+v, want [%x]", tx.recordedReads, uk.span.Start)
		}
		if kind, _, _ := keyspace.GroupID(uk.span.Start); kind != keys.UniqueEntry {
			t.Fatalf("uniqueTargetKey kind = %v, want UniqueEntry", kind)
		}
	})
}
