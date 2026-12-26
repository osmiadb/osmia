package ddl

import (
	"bytes"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

type recordingTxn struct {
	*memTxn
	deletedKeys   [][]byte
	deletedRanges []keyspace.Span
}

func (r *recordingTxn) Delete(key []byte) error {
	r.deletedKeys = append(r.deletedKeys, bytes.Clone(key))
	return r.memTxn.Delete(key)
}

func (r *recordingTxn) DeleteRange(lower []byte, upper opt.Val[[]byte]) error {
	var end []byte
	if u, ok := upper.Get(); ok {
		end = bytes.Clone(u)
	}
	r.deletedRanges = append(r.deletedRanges, keyspace.Span{Start: bytes.Clone(lower), End: end})
	return r.memTxn.DeleteRange(lower, upper)
}

func ddlTestJobID(tail byte) ids.JobID {
	var b [16]byte
	b[0] = 0x01
	b[1] = 0x95
	b[15] = tail
	id, _ := ids.JobIDFromBytes(b[:])
	return id
}

func TestDropTableAndSchemaEnforceLeasesAndPointDelete0x29(t *testing.T) {
	base := namespaceWith(t)
	tx := &recordingTxn{memTxn: base}
	jDDL := ddlTestJobID(0x20)
	jDML := ddlTestJobID(0x05)
	d, found, err := catalog.Get(tx.get).Descriptor(3)
	if err != nil || !found {
		t.Fatalf("descriptor 3: found=%t err=%v", found, err)
	}
	tbl := d.(*catalog.Table).Clone()
	idxCol, err := tbl.AddColumn("k", int64Type)
	if err != nil {
		t.Fatal(err)
	}
	idxID, err := tbl.AddIndex(idxCol)
	if err != nil {
		t.Fatal(err)
	}
	tbl.Indexes[0].Stage = catalog.StageDeleteOnly
	tbl.PendingDDL = []catalog.PendingDDL{catalog.PendingAddIndex{Header: catalog.PendingDDLHeader{JobID: jDDL, Stage: catalog.StageDeleteOnly}, IndexID: idxID}}
	tbl.DMLReservation = opt.Some(catalog.DMLSlotReservation{JobID: jDML, StopSeq: 1, Paused: false})
	if err := putDefinition(tx, tbl, "billing.invoices"); err != nil {
		t.Fatal(err)
	}
	leaseKey1 := keyspace.TableJobLeaseKey(3, "shard_1")
	leaseKey2 := keyspace.TableJobLeaseKey(3, "shard_2")
	ep, err := keyspace.EncodeTableJobLeaseEpoch(ids.LeaseEpoch(7))
	if err != nil {
		t.Fatal(err)
	}
	_ = tx.Put(leaseKey1, ep)
	_ = tx.Put(leaseKey2, ep)

	// DROP TABLE without CASCADE returns TableJobLeaseError unwrapping to JOB_IN_PROGRESS with smallest job ID.
	_, err = DropTable(tx, 2, "invoices", "billing.invoices", 3, false)
	le, ok := errors.AsType[*TableJobLeaseError](err)
	if !ok || len(le.Shards) != 2 || le.Shards[0] != "shard_1" || le.Shards[1] != "shard_2" {
		t.Fatalf("DropTable without CASCADE = %v, want TableJobLeaseError for shard_1, shard_2", err)
	}
	de, ok := errors.AsType[*dberr.Error](err)
	gotJobID, hasJobID := "", false
	if ok {
		gotJobID, hasJobID = de.Value(reasons.MetadataJobId)
	}
	if !ok || de.Reason() != reasons.JobInProgress || !hasJobID || gotJobID != jDML.String() {
		t.Fatalf("DropTable unwrap = %v, want JOB_IN_PROGRESS with smallest jobId %s", err, jDML)
	}

	// DROP SCHEMA without CASCADE returns the same TableJobLeaseError.
	_, err = DropNamespace(tx, statementAccount(t), 2, "billing", false)
	if _, ok := errors.AsType[*TableJobLeaseError](err); !ok {
		t.Fatalf("DropNamespace without CASCADE = %v, want TableJobLeaseError", err)
	}

	// DROP TABLE with CASCADE kills both PendingDDL and DMLReservation and point-deletes 0x29 only (no DeleteRange on 0x29).
	killed, err := DropTable(tx, 2, "invoices", "billing.invoices", 3, true)
	if err != nil {
		t.Fatalf("DropTable CASCADE: %v", err)
	}
	if len(killed) != 2 {
		t.Fatalf("killed = %v, want 2 jobs (%s, %s)", killed, jDDL, jDML)
	}
	var gotLease1, gotLease2 bool
	for _, k := range tx.deletedKeys {
		if bytes.Equal(k, leaseKey1) {
			gotLease1 = true
		}
		if bytes.Equal(k, leaseKey2) {
			gotLease2 = true
		}
	}
	if !gotLease1 || !gotLease2 {
		t.Fatalf("DROP CASCADE missed 0x29 point deletes: got1=%t got2=%t", gotLease1, gotLease2)
	}
	for _, sp := range tx.deletedRanges {
		if bytes.HasPrefix(sp.Start, keys.TableJobLease.Tag()) {
			t.Fatalf("DROP CASCADE emitted TableDeleteRange on 0x29: %+v", sp)
		}
	}
}
