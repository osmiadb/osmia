package jobcheck

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func dmlTestJobID(b byte) ids.JobID {
	var raw [ids.JobIDSize]byte
	raw[0] = 0x01
	raw[1] = 0x95
	raw[15] = b
	jid, err := ids.JobIDFromBytes(raw[:])
	if err != nil {
		panic(err)
	}
	return jid
}

func makeDMLTenantTable(id ids.ObjectID, tt ids.TenantTypeID) *catalog.Table {
	tenantType := types.NominalOf(types.NominalTarget{
		ID:       ids.ObjectID(tt),
		Schema:   catalog.PublicName,
		Name:     sqlmodel.TenantTypeName,
		IsTenant: true,
	}, types.Of(types.String))
	return &catalog.Table{
		ID:              id,
		KeyVersion:      catalog.KeyVersion1,
		MaxColumnID:     4,
		MaxConstraintID: 1,
		TenantColumn:    1,
		TenantType:      tt,
		Columns: []catalog.Column{
			{ID: 1, Name: "g", Type: tenantType},
			{ID: 2, Name: "id", Type: types.Of(types.Int64)},
			{ID: 3, Name: "n", Type: types.Of(types.Int64)},
			{ID: 4, Name: "big", Type: types.Of(types.Bytes)},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{2}},
	}
}

func makeDMLGlobalTable(id ids.ObjectID) *catalog.Table {
	nullTS, err := types.NullableOf(types.Of(types.Timestamp))
	if err != nil {
		panic(err)
	}
	return &catalog.Table{
		ID:              id,
		KeyVersion:      catalog.KeyVersion1,
		MaxColumnID:     4,
		MaxConstraintID: 1,
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: types.Of(types.Int64)},
			{ID: 2, Name: "n", Type: types.Of(types.Int64)},
			{ID: 3, Name: "ts", Type: nullTS},
			{ID: 4, Name: "big", Type: types.Of(types.Bytes)},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
}

func encodeRowKV(t *testing.T, tbl *catalog.Table, vals []types.Value) (key, val []byte, pk []byte) {
	t.Helper()
	ct := codec.Table{TableRef: catalog.TableRef{Def: tbl}}
	row, err := codec.Encode(ct, vals)
	if err != nil {
		t.Fatal(err)
	}
	_, pkBytes, err := codec.RowKeyTenantAndPK(tbl, &row)
	if err != nil {
		t.Fatal(err)
	}
	return row.Key(), row.Value(), pkBytes
}

func encodeDMLJobRec(t *testing.T, jid ids.JobID, spec jobfmt.DMLJobSpec, status jobfmt.JobStatus, stopSeq, processed uint64) []byte {
	t.Helper()
	b, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            jid,
		Statement:     "",
		Status:        status,
		ProcessedRows: processed,
		StartedAt:     100,
		StopSeq:       stopSeq,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          spec,
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func encodeNamePut(t *testing.T, name string, id ids.ObjectID) logentry.TablePut {
	t.Helper()
	v, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: id})
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TablePut{Key: keyspace.NameKey(catalog.PublicID, name), Value: v}
}

func mustKey(t *testing.T, fn func() ([]byte, error)) []byte {
	t.Helper()
	k, err := fn()
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func mustEncodePayload(t *testing.T, sql string, params ...jobfmt.NamedParamValue) []byte {
	t.Helper()
	b, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{RawSQL: sql, Params: params, ReferencedTableIDs: nil})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustEncodeCursor(t *testing.T, stopSeq, processed uint64, pk []byte) []byte {
	t.Helper()
	b, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{StopSeq: stopSeq, ProcessedRows: processed, PrimaryKey: pk})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestDMLCheckIntervalReplayZeroMatchFrozenNowAndExternalCells(t *testing.T) {
	tbl := makeDMLGlobalTable(10)
	frozen := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	frozenTS, err := timeval.TimestampFromUnix(frozen.Unix(), int32(frozen.Nanosecond()))
	if err != nil {
		t.Fatal(err)
	}
	bigPre := bytes.Repeat([]byte("a"), 700)
	bigPost := bytes.Repeat([]byte("b"), 700)
	k1, v1, pk1 := encodeRowKV(t, tbl, []types.Value{types.Int64Value(1), types.Int64Value(10), types.Null(), types.BytesValue(string(bigPre))})
	k2, v2, pk2 := encodeRowKV(t, tbl, []types.Value{types.Int64Value(2), types.Int64Value(0), types.Null(), types.BytesValue("s")})
	k3, v3, _ := encodeRowKV(t, tbl, []types.Value{types.Int64Value(3), types.Int64Value(20), types.Null(), types.BytesValue("t")})
	_, v1New, _ := encodeRowKV(t, tbl, []types.Value{types.Int64Value(1), types.Int64Value(11), types.TimestampValue(frozenTS), types.BytesValue(string(bigPost))})

	_, v3New, _ := encodeRowKV(t, tbl, []types.Value{types.Int64Value(3), types.Int64Value(21), types.TimestampValue(frozenTS), types.BytesValue("t")})
	jid := dmlTestJobID(1)
	spec := jobfmt.DMLJobSpec{
		Scope:             jobfmt.DMLGlobal{LeaseEpoch: 1},
		Statement:         jobfmt.DMLUpdate{},
		TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)),
		TargetTableID:     tbl.ID,
		FrozenNow:         ids.EpochMicrosOf(frozen),
	}
	noTn := keyspace.NoTenant()
	activeKey := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, jid) })
	payloadKey := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, jid) })
	cursorKey := mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(noTn, jid) })
	termKey := keyspace.JobKey(jid)
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: shardmap.GlobalID}}}

	base := []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, tbl), encodeNamePut(t, "d", tbl.ID)}}},
		{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: k1, Value: v1},
			logentry.TablePut{Key: k2, Value: v2},
			logentry.TablePut{Key: k3, Value: v3},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: activeKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: payloadKey, Value: mustEncodePayload(t, "UPDATE d SET n = n + 1, ts = NOW(), big = CASE WHEN id = 1 THEN $b ELSE big END WHERE n > 0", jobfmt.NamedParamValue{Name: "b", ValueBytes: mustEncodeParam(t, types.BytesValue(string(bigPost)))})},
		}}},
		// Chunk 1: updates row 1 (with > 512 B column) and advances cursor to pk1.
		{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: k1, Value: v1New},
			logentry.TablePut{Key: cursorKey, Value: mustEncodeCursor(t, 0, 1, pk1)},
		}}},
		// Chunk 2: scans row 2 where n=0 (0-match interval!) and advances cursor cleanly to pk2.
		{ShardID: shardmap.GlobalID, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: cursorKey, Value: mustEncodeCursor(t, 0, 1, pk2)},
		}}},
		// Chunk 3 (terminal): updates row 3 and marks SUCCEEDED.
		{ShardID: shardmap.GlobalID, LSN: 6, Entry: logentry.Entry{LSN: 6, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: k3, Value: v3New},
			logentry.TableDelete{Key: activeKey},
			logentry.TableDelete{Key: payloadKey},
			logentry.TableDelete{Key: cursorKey},
			logentry.TablePut{Key: termKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusSucceeded{FinishedAt: 200}, 0, 2)},
		}}},
	}

	fClean := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: base, Findings: fClean}); err != nil {
		t.Fatalf("clean DML check failed: %v", err)
	}
	if vs := fClean.Violations(); len(vs) != 0 {
		t.Fatalf("clean DML check violations = %+v, want none", vs)
	}

	// Defect 1 shape: drop last row mutation (row 3) on chunk 3 while reaching EndOfScope -> JB-2.
	dropped := append([]RawFrame(nil), base...)
	dropped[5] = RawFrame{ShardID: shardmap.GlobalID, LSN: 6, Entry: logentry.Entry{LSN: 6, CatalogVersion: 1, Mutations: []logentry.Mutation{
		logentry.TableDelete{Key: activeKey},
		logentry.TableDelete{Key: payloadKey},
		logentry.TableDelete{Key: cursorKey},
		logentry.TablePut{Key: termKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusSucceeded{FinishedAt: 200}, 0, 1)},
	}}}
	fDrop := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: dropped, Findings: fDrop}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fDrop.Violations(), "JB-2", "omitted PUT") {
		t.Fatalf("dropped-row violations = %+v, want JB-2 omitted PUT", fDrop.Violations())
	}

	// Defect 2 shape: skip cursor advance (C_next == C_prev == pk1) -> JB-2.
	stalled := append([]RawFrame(nil), base[:5]...)
	stalled[4] = RawFrame{ShardID: shardmap.GlobalID, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 1, Mutations: []logentry.Mutation{
		logentry.TablePut{Key: cursorKey, Value: mustEncodeCursor(t, 0, 1, pk1)},
	}}}
	fStall := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: stalled, Findings: fStall}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fStall.Violations(), "JB-2", "did not advance cursor strictly") {
		t.Fatalf("cursor-stall violations = %+v, want JB-2 cursor stall", fStall.Violations())
	}
}

func TestDMLCheckCrossTenantBleedFenceAndPostDrop(t *testing.T) {
	tt := ids.TenantTypeID(sqlmodel.TenantType)
	tbl := makeDMLTenantTable(20, tt)
	tn1 := keyspace.ForTenant(tt, "t1")
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: "shard_1"}}}
	sid := ids.ShardID("shard_1")

	k1, v1, pk1 := encodeRowKV(t, tbl, []types.Value{types.StringValue("t1"), types.Int64Value(1), types.Int64Value(1), types.BytesValue("x")})
	k2, v2, _ := encodeRowKV(t, tbl, []types.Value{types.StringValue("t2"), types.Int64Value(1), types.Int64Value(1), types.BytesValue("y")})
	_, v1New, _ := encodeRowKV(t, tbl, []types.Value{types.StringValue("t1"), types.Int64Value(1), types.Int64Value(2), types.BytesValue("x")})
	_, v2New, _ := encodeRowKV(t, tbl, []types.Value{types.StringValue("t2"), types.Int64Value(1), types.Int64Value(2), types.BytesValue("y")})

	jid := dmlTestJobID(2)
	fenceSum := sha256.Sum256([]byte("tok-a"))
	specUnbound := jobfmt.DMLJobSpec{
		Scope: jobfmt.DMLSingleTenant{
			Tenant:                jobfmt.JobTenantRef{TypeID: tt, ID: "t1", TypeName: opt.None[string]()},
			Registration:          jobfmt.DMLRegistrationUnbound{},
			LeaseEpoch:            1,
			CredentialTenantBound: false,
		},
		Statement:         jobfmt.DMLUpdate{},
		TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)),
		TargetTableID:     tbl.ID,
		FrozenNow:         100,
	}
	specBound := specUnbound
	specBound.Scope = jobfmt.DMLSingleTenant{
		Tenant:                jobfmt.JobTenantRef{TypeID: tt, ID: "t1", TypeName: opt.None[string]()},
		Registration:          jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: fenceSum},
		LeaseEpoch:            1,
		CredentialTenantBound: false,
	}

	activeKey := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, jid) })
	payloadKey := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, jid) })
	cursorKey := mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(tn1, jid) })
	fenceKey := mustKey(t, func() ([]byte, error) { return keyspace.TenantFenceKey(tn1) })
	fenceVal := keyspace.EncodeTenantFence(keyspace.TenantFence{TokenDigest: fenceSum, FencedAtMicros: 50})

	// Defect 3 shape: single-tenant chunk mutates row of tn2 -> JB-4 / TN-1.
	bleedFrames := []RawFrame{
		{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, tbl), encodeNamePut(t, "td", tbl.ID)}}},
		{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: k1, Value: v1},
			logentry.TablePut{Key: k2, Value: v2},
		}}},
		{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: activeKey, Value: encodeDMLJobRec(t, jid, specUnbound, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: payloadKey, Value: mustEncodePayload(t, "UPDATE td SET n = n + 1")},
		}}},
		{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: k1, Value: v1New},
			logentry.TablePut{Key: k2, Value: v2New},
			logentry.TablePut{Key: cursorKey, Value: mustEncodeCursor(t, 0, 2, pk1)},
		}}},
	}
	fBleed := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: bleedFrames, Findings: fBleed}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fBleed.Violations(), "JB-4", "TN-1") {
		t.Fatalf("cross-tenant bleed violations = %+v, want JB-4 TN-1", fBleed.Violations())
	}

	// Fence TN-4: unbound job fails on fenced tenant; bound job with matching digest succeeds.
	unboundFence := []RawFrame{
		bleedFrames[0], bleedFrames[1],
		{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: fenceKey, Value: fenceVal},
			logentry.TablePut{Key: activeKey, Value: encodeDMLJobRec(t, jid, specUnbound, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: payloadKey, Value: mustEncodePayload(t, "UPDATE td SET n = n + 1")},
		}}},
		{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: k1, Value: v1New},
			logentry.TablePut{Key: cursorKey, Value: mustEncodeCursor(t, 0, 1, pk1)},
		}}},
	}
	fUnbound := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: unboundFence, Findings: fUnbound}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fUnbound.Violations(), "JB-4", "TN-4") {
		t.Fatalf("unbound fence violations = %+v, want JB-4 TN-4", fUnbound.Violations())
	}

	boundFence := append([]RawFrame(nil), unboundFence...)
	boundFence[2] = RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
		logentry.TablePut{Key: fenceKey, Value: fenceVal},
		logentry.TablePut{Key: activeKey, Value: encodeDMLJobRec(t, jid, specBound, jobfmt.StatusRunning{}, 0, 0)},
		logentry.TablePut{Key: payloadKey, Value: mustEncodePayload(t, "UPDATE td SET n = n + 1")},
	}}}
	fBound := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: boundFence, Findings: fBound}); err != nil {
		t.Fatal(err)
	}
	if vs := fBound.Violations(); len(vs) != 0 {
		t.Fatalf("bound fence violations = %+v, want none", vs)
	}

	// Defect 4 shape: PAUSED 0x2a survives post-drop sync, and 0x29 survives post-drop on Meta.
	leaseKey := keyspace.TableJobLeaseKey(tbl.ID, sid)
	leaseVal, err := keyspace.EncodeTableJobLeaseEpoch(1)
	if err != nil {
		t.Fatal(err)
	}
	dropFrames := []RawFrame{
		{ShardID: shardmap.MetaID, LSN: 1, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, tbl), logentry.TablePut{Key: leaseKey, Value: leaseVal}}}},
		{ShardID: shardmap.MetaID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 2, Mutations: []logentry.Mutation{logentry.TableDelete{Key: catalog.DescriptorKey(tbl.ID)}}}},
		bleedFrames[0],
		{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: activeKey, Value: encodeDMLJobRec(t, jid, specUnbound, jobfmt.StatusPaused{}, 1, 0)},
			logentry.TablePut{Key: payloadKey, Value: mustEncodePayload(t, "UPDATE td SET n = n + 1")},
		}}},
		{ShardID: sid, LSN: 3, IsSync: true, Entry: logentry.Entry{LSN: 3, CatalogVersion: 2, Mutations: []logentry.Mutation{logentry.TableDelete{Key: catalog.DescriptorKey(tbl.ID)}}}},
	}
	fDrop := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: dropFrames, Findings: fDrop}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fDrop.Violations(), "JB-3", "active_dml_job (0x2a)") {
		t.Fatalf("post-drop 0x2a violations = %+v, want JB-3 active_dml_job (0x2a)", fDrop.Violations())
	}
	if !hasInvariant(fDrop.Violations(), "JB-3", "table_job_lease (0x29)") {
		t.Fatalf("post-drop 0x29 violations = %+v, want JB-3 table_job_lease (0x29)", fDrop.Violations())
	}
}

func TestDMLCheckFailedStopBarrierAndInsertSelectOnConflict(t *testing.T) {
	src := makeDMLGlobalTable(30)
	dst := makeDMLGlobalTable(31)
	sk1, sv1, spk1 := encodeRowKV(t, src, []types.Value{types.Int64Value(1), types.Int64Value(10), types.Null(), types.BytesValue("a")})
	dk1, dv1, _ := encodeRowKV(t, dst, []types.Value{types.Int64Value(1), types.Int64Value(99), types.Null(), types.BytesValue("old")})

	jid := dmlTestJobID(3)
	spec := jobfmt.DMLJobSpec{
		Scope:             jobfmt.DMLGlobal{LeaseEpoch: 1},
		Statement:         jobfmt.DMLInsertSelect{Source: src.ID, SourceNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), HasConflictUpdate: false},
		TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)),
		TargetTableID:     dst.ID,
		FrozenNow:         100,
	}
	noTn := keyspace.NoTenant()
	activeKey := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, jid) })
	payloadKey := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, jid) })
	cursorKey := mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(noTn, jid) })
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: shardmap.GlobalID}}}

	// INSERT ... SELECT ... ON CONFLICT DO NOTHING skips conflicting row 1 with 0 mutations and advances cursor cleanly!
	frames := []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
			makeDescPut(t, src), encodeNamePut(t, "src_t", src.ID),
			makeDescPut(t, dst), encodeNamePut(t, "dst_t", dst.ID),
		}}},
		{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: sk1, Value: sv1},
			logentry.TablePut{Key: dk1, Value: dv1},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: activeKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: payloadKey, Value: mustEncodePayload(t, "INSERT INTO dst_t (id, n, ts, big) SELECT id, n, ts, big FROM src_t ON CONFLICT (id) DO NOTHING")},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: cursorKey, Value: mustEncodeCursor(t, 0, 0, spk1)},
		}}},
		// FAILED transition (stop_seq=1), followed by stale chunk at stop_seq=0 -> JB-3.
		{ShardID: shardmap.GlobalID, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: activeKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusFailed{
				FinishedAt:   opt.None[ids.EpochMicros](),
				Failure:      jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "check failed"},
				FailedTenant: opt.None[jobfmt.JobTenantRef](),
			}, 1, 0)},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 6, Entry: logentry.Entry{LSN: 6, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: cursorKey, Value: mustEncodeCursor(t, 0, 0, spk1)},
		}}},
	}
	f := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: frames, Findings: f}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(f.Violations(), "JB-3", "FAILED barrier") {
		t.Fatalf("FAILED barrier violations = %+v, want JB-3 FAILED barrier", f.Violations())
	}
}

func TestJobCheckTenantLayoutMismatch(t *testing.T) {
	authBase := ids.ObjectID(sqlmodel.AuthTenantLayout().Base())
	nv, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindType, ID: authBase})
	if err != nil {
		t.Fatal(err)
	}
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: "shard_1"}}}
	frames := []RawFrame{
		{
			ShardID: "shard_1",
			LSN:     1,
			IsSync:  true,
			Entry: logentry.Entry{
				LSN:            1,
				CatalogVersion: 1,
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: keyspace.NameKey(catalog.PublicID, sqlmodel.TenantTypeName), Value: nv},
				},
			},
		},
	}
	fAuth := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, Layout: sqlmodel.AuthTenantLayout(), RawFrames: frames, Findings: fAuth}); err != nil {
		t.Fatalf("AuthTenantLayout Check: %v", err)
	}
	if vs := fAuth.Violations(); len(vs) != 0 {
		t.Fatalf("AuthTenantLayout violations = %+v, want none", vs)
	}
	fDefault := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: frames, Findings: fDefault}); err != nil {
		t.Fatalf("default Layout Check: %v", err)
	}
	if !hasInvariant(fDefault.Violations(), "TX-5", "tenant type h_tenant has object ID") {
		t.Fatalf("default Layout violations = %+v, want TX-5 tenant type h_tenant mismatch", fDefault.Violations())
	}
}

func mustEncodeParam(t *testing.T, v types.Value) []byte {
	t.Helper()
	b, err := codec.EncodeParamValue(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func hasInvariant(vs []history.Violation, inv, part string) bool {
	for _, v := range vs {
		if v.Invariant == inv && strings.Contains(v.Message, part) {
			return true
		}
	}
	return false
}
