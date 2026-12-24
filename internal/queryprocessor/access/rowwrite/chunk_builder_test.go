package rowwrite

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func prepareCodec(def *catalog.Table) *codec.Table {
	t := codec.Prepare(catalog.TableRef{Def: def, Name: "public.cb", NameIdent: identOf("public", "cb")})
	return &t
}

func testJobID(t *testing.T, tag byte) ids.JobID {
	t.Helper()
	b := make([]byte, ids.JobIDSize)
	b[0] = tag
	jid, err := ids.JobIDFromBytes(b)
	if err != nil {
		t.Fatal(err)
	}
	return jid
}

func TestChunkBuilderFenceAbortsOnMismatchOrDrop(t *testing.T) {
	jid1 := testJobID(t, 1)
	jid2 := testJobID(t, 2)
	expected := catalog.PendingDDLHeader{JobID: jid1, StopSeq: 3, Stage: catalog.StageWriteOnly, Paused: false}

	baseDef := indexed(t, 30)
	colID, err := baseDef.AddColumn("added", nullInt64)
	if err != nil {
		t.Fatal(err)
	}
	baseDef.Columns[len(baseDef.Columns)-1].Stage = catalog.StageWriteOnly
	baseDef.Columns[len(baseDef.Columns)-1].Default = &catalog.Expression{SQL: "0"}
	baseDef.Columns[len(baseDef.Columns)-1].HasOriginDefault = true
	baseDef.Columns[len(baseDef.Columns)-1].OriginDefault = originOf(t, baseDef.Columns[len(baseDef.Columns)-1], types.Int64Value(0))
	withPending := func(entries ...catalog.PendingDDL) *catalog.Table {
		d := baseDef.Clone()
		d.PendingDDL = entries
		return d
	}
	matching := withPending(catalog.PendingBackfillColumn{Header: expected, ColumnID: colID})
	otherIdx, _ := matching.AddIndex(3)
	matchingMulti := matching.Clone()
	matchingMulti.Indexes[len(matchingMulti.Indexes)-1].Stage = catalog.StageDeleteOnly
	matchingMulti.PendingDDL = append(matchingMulti.PendingDDL, catalog.PendingAddIndex{
		Header:  catalog.PendingDDLHeader{JobID: jid2, StopSeq: 1, Stage: catalog.StageDeleteOnly, Paused: false},
		IndexID: otherIdx,
	})

	cases := []struct {
		name     string
		expected catalog.PendingDDLHeader
		def      *catalog.Table
		wantErr  error
	}{
		{"matching single", expected, matching, nil},
		{"matching one of many", expected, matchingMulti, nil},
		{"dropped table", expected, nil, ErrChunkFenceChanged},
		{"missing pending DDL", expected, withPending(), ErrChunkFenceChanged},
		{"changed JobID", expected, withPending(catalog.PendingBackfillColumn{Header: catalog.PendingDDLHeader{JobID: jid2, StopSeq: 3, Stage: catalog.StageWriteOnly}, ColumnID: colID}), ErrChunkFenceChanged},
		{"changed StopSeq", expected, withPending(catalog.PendingBackfillColumn{Header: catalog.PendingDDLHeader{JobID: jid1, StopSeq: 4, Stage: catalog.StageWriteOnly}, ColumnID: colID}), ErrChunkFenceChanged},
		{"changed Stage", expected, withPending(catalog.PendingBackfillColumn{Header: catalog.PendingDDLHeader{JobID: jid1, StopSeq: 3, Stage: catalog.StageDeleteOnly}, ColumnID: colID}), ErrChunkFenceChanged},
		{"paused in descriptor", expected, withPending(catalog.PendingBackfillColumn{Header: catalog.PendingDDLHeader{JobID: jid1, StopSeq: 3, Stage: catalog.StageWriteOnly, Paused: true}, ColumnID: colID}), ErrChunkFenceChanged},
		{"expected paused", catalog.PendingDDLHeader{JobID: jid1, StopSeq: 3, Stage: catalog.StageWriteOnly, Paused: true}, withPending(catalog.PendingBackfillColumn{Header: catalog.PendingDDLHeader{JobID: jid1, StopSeq: 3, Stage: catalog.StageWriteOnly, Paused: true}, ColumnID: colID}), ErrChunkFenceChanged},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cb := ChunkBuilder{Expected: tc.expected}
			err := cb.Truncation(baseDef, tc.def)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ChunkBuilder.Truncation = %v, want %v", err, tc.wantErr)
			}
			err = cb.Rows(&rows{t: prepareCodec(baseDef)}, tc.def, nil, func([]byte) ([]byte, bool, error) { return nil, false, nil }, newSink())
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ChunkBuilder.Rows = %v, want %v", err, tc.wantErr)
			}
		})
	}

	// Verify ChunkBuilder also aborts via tx.BuildAgain when table is dropped.
	snap := &accessTestSnap{values: map[string][]byte{string(catalog.DescriptorKey(baseDef.ID)): encodedDefinition(t, matching)}, lsn: 1}
	tx := txn.New(snap, &accessTestLeader{}, account.NewRequest(t.Context(), tenant.Key{}, account.User))
	rowKey, err := prepareCodec(matching).RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.PutRow(rowKey, nil, &rows{t: prepareCodec(matching)}); err != nil {
		t.Fatal(err)
	}
	req, _, err := tx.Request()
	if err != nil {
		t.Fatal(err)
	}
	_, err = tx.BuildAgain(req, &accessTestSnap{values: map[string][]byte{}, lsn: 2}, catalog.NewVersions().Take(2), ChunkBuilder{Expected: expected})
	if !errors.Is(err, ErrChunkFenceChanged) {
		t.Fatalf("tx.BuildAgain with dropped table and ChunkBuilder = %v, want ErrChunkFenceChanged", err)
	}
}
