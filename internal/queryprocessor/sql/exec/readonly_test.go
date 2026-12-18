package exec

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Each method of ReadOnly that writes writes nothing, returns the zero
// values and the error of the write, and keeps that error for WriteErr.
// The first write keeps the error, and a later write returns the same one.
func TestReadOnlyKeepsTheErrorOfEachWrite(t *testing.T) {
	writes := map[string]func(r *ReadOnly) (zero bool, err error){
		"Put":         func(r *ReadOnly) (bool, error) { r.Put(nil, nil); return true, nil },
		"PutOnCommit": func(r *ReadOnly) (bool, error) { r.PutOnCommit(nil, nil, nil); return true, nil },
		"Delete":      func(r *ReadOnly) (bool, error) { r.Delete(nil); return true, nil },
		"PutRow":      func(r *ReadOnly) (bool, error) { r.PutRow(nil, nil, nil); return true, nil },
		"DeleteRow":   func(r *ReadOnly) (bool, error) { r.DeleteRow(nil, nil); return true, nil },
		"DeleteRange": func(r *ReadOnly) (bool, error) { return true, r.DeleteRange(nil, nil) },
		"DeleteRanges": func(r *ReadOnly) (bool, error) {
			return true, r.DeleteRanges(nil)
		},
		"Require":   func(r *ReadOnly) (bool, error) { r.Require(nil); return true, nil },
		"Truncated": func(r *ReadOnly) (bool, error) { r.Truncated(nil, tenant.Key{}); return true, nil },
		"CatalogBytes": func(r *ReadOnly) (bool, error) {
			n, err := r.CatalogBytes()
			return n == 0, err
		},
		"TenantTypes": func(r *ReadOnly) (bool, error) {
			n, err := r.TenantTypes()
			return n == 0, err
		},
		"NewObjectID": func(r *ReadOnly) (bool, error) {
			id, err := r.NewObjectID()
			return id == 0, err
		},
		"TakeNumber": func(r *ReadOnly) (bool, error) {
			n, err := r.TakeNumber(commitrequest.Mark{}, 0)
			return n == 0, err
		},
		"RaiseCounter": func(r *ReadOnly) (bool, error) { return true, r.RaiseCounter(commitrequest.Mark{}, 0, 0) },
		"RaiseOnCommit": func(r *ReadOnly) (bool, error) {
			return true, r.RaiseOnCommit(commitrequest.Mark{}, 0, 0)
		},
		"Inserted": func(r *ReadOnly) (bool, error) { r.Inserted(nil, nil); return true, nil },
		"Emit": func(r *ReadOnly) (bool, error) {
			e, err := r.Emit(0, catalog.KindStream, "", logentry.StreamEvent{}, commitrequest.Schedule{}, 0)
			return e == (txn.Emitted{}), err
		},
		"Trigger": func(r *ReadOnly) (bool, error) {
			e, err := r.Trigger(0, "", logentry.StreamEvent{}, false, 0)
			return e == (txn.Emitted{}), err
		},
		"NameReceipt": func(r *ReadOnly) (bool, error) { return true, r.NameReceipt(streamkey.Receipt{}) },
		"Cancel":      func(r *ReadOnly) (bool, error) { return true, r.Cancel(streamkey.Receipt{}) },
		"CancelNamed": func(r *ReadOnly) (bool, error) {
			found, err := r.CancelNamed(0, catalog.KindStream, "", keyspace.Tenant{}, "")
			return !found, err
		},
		"Settle": func(r *ReadOnly) (bool, error) { return true, r.Settle(commitrequest.ConsumerSettle{}) },
		"TakeDeadLetters": func(r *ReadOnly) (bool, error) {
			take, err := r.TakeDeadLetters(txn.DeadLetterOwner{}, false)
			return take == nil, err
		},
		"InsertDeadLetter": func(r *ReadOnly) (bool, error) {
			n, err := r.InsertDeadLetter(txn.DeadLetterOwner{}, commitrequest.ConsumerInsertDLQ{})
			return n == 0, err
		},
		"Seek":           func(r *ReadOnly) (bool, error) { return true, r.Seek(commitrequest.ConsumerSeek{}, "") },
		"TruncateStream": func(r *ReadOnly) (bool, error) { r.TruncateStream(0, "", tenant.Key{}); return true, nil },
		"TruncateQueue":  func(r *ReadOnly) (bool, error) { r.TruncateQueue(0, "", tenant.Key{}); return true, nil },
		"PurgeStreams":   func(r *ReadOnly) (bool, error) { r.PurgeStreams(tenant.Key{}, false); return true, nil },
		"CheckDrained":   func(r *ReadOnly) (bool, error) { return true, r.CheckDrained(tenant.Key{}) },
	}
	returnsError := map[string]bool{
		"DeleteRanges": true, "CatalogBytes": true, "TenantTypes": true, "NewObjectID": true,
		"TakeNumber": true, "RaiseCounter": true, "RaiseOnCommit": true, "Emit": true, "Trigger": true,
		"NameReceipt": true, "Cancel": true, "CancelNamed": true, "Settle": true,
		"TakeDeadLetters": true, "InsertDeadLetter": true, "Seek": true, "CheckDrained": true,
	}
	const want = "the executor wrote in a query, and a query only reads"
	for name, write := range writes {
		t.Run(name, func(t *testing.T) {
			var r ReadOnly
			zero, err := write(&r)
			if !zero {
				t.Errorf("%s returned a value that is not zero", name)
			}
			kept := r.WriteErr()
			if kept == nil || kept.Error() != want {
				t.Fatalf("WriteErr after %s = %v, want %q", name, kept, want)
			}
			if returnsError[name] && !errors.Is(err, kept) {
				t.Errorf("%s returned %v, want the kept error %v", name, err, kept)
			}
			_, again := writes["CatalogBytes"](&r)
			if !errors.Is(again, kept) || !errors.Is(r.WriteErr(), kept) {
				t.Errorf("a later write returned %v and kept %v, want the first error %v", again, r.WriteErr(), kept)
			}
		})
	}
}

// The methods of ReadOnly that record a use for the commit, or report what
// the transaction wrote, record nothing and keep no error: a query calls
// them as any statement does.
func TestReadOnlyRecordsNoUse(t *testing.T) {
	var r ReadOnly
	r.UseTable(0, "", "")
	r.UseType(0, "", "")
	r.UseLink(0, 0, "", "")
	r.DeferDDLCheck(nil)
	r.UseColumns(nil, "", "", txn.ColumnUse{})
	r.UseEventColumns(0, nil, "", "", txn.ColumnUse{})
	r.UseStream(0, "", "")
	r.UseQueue(0, "", "")
	r.UseSchedule(0, "", "")
	if r.Wrote([]byte("k")) {
		t.Error("Wrote reported a write")
	}
	if r.HasTruncated(0, tenant.Key{}) {
		t.Error("HasTruncated reported a truncate")
	}
	if def, values, found := r.LastInserted(0); def != nil || values != nil || found {
		t.Errorf("LastInserted = %v, %v, %v, want no row", def, values, found)
	}
	if n := r.Emits(); n != 0 {
		t.Errorf("Emits = %d, want 0", n)
	}
	if err := r.WriteErr(); err != nil {
		t.Errorf("WriteErr = %v, want nil", err)
	}
}
