package txn

import (
	"math"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func TestBeginStatementRejectsNegativeStep(t *testing.T) {
	tx := New(newSnapshot(1), &counter{}, request(t))
	for _, step := range []int{-1, math.MinInt} {
		if stmt, err := tx.BeginStatement(step); err == nil || stmt != nil {
			t.Fatalf("BeginStatement(%d) = (%v, %v), want (nil, error)", step, stmt, err)
		}
		if tx.step != -1 {
			t.Fatalf("tx.step after rejected BeginStatement(%d) = %d, want -1", step, tx.step)
		}
	}
	if stmt, err := tx.BeginStatement(0); err != nil || stmt == nil {
		t.Fatalf("BeginStatement(0) = (%v, %v), want non-nil statement", stmt, err)
	}
	if tx.step != 0 {
		t.Fatalf("tx.step = %d, want 0", tx.step)
	}
	if _, err := tx.BeginStatement(3); err != nil {
		t.Fatalf("BeginStatement(3): %v", err)
	}
	if _, err := tx.BeginStatement(-2); err == nil {
		t.Fatal("BeginStatement(-2) succeeded, want error")
	}
	if tx.step != 3 {
		t.Fatalf("tx.step after rejected BeginStatement(-2) = %d, want 3", tx.step)
	}
}

func fullTx(t *testing.T) *Tx {
	t.Helper()
	tx := New(newSnapshot(1), &counter{}, request(t))
	pad := []byte("pad")
	if err := tx.Put(pad, make([]byte, account.WritesMax-len(pad))); err != nil {
		t.Fatalf("padding tx to WritesMax: %v", err)
	}
	return tx
}

func TestEveryTxMutatorReturnsTxTooLargeImmediately(t *testing.T) {
	def := tableOf(t, 7, 1)
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	chunkKey, err := tablekey.BitmapForwardKey(7, 1, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(1)), 0)
	if err != nil {
		t.Fatal(err)
	}
	autoKey, err := tablekey.AutoIncrementKey(7, 1, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	autoMark := commitrequest.Mark{Key: autoKey, Value: commitrequest.Counter}
	receipt := streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: 3, EventID: [16]byte{1}, Token: streamkey.NewReceiptToken(5), Tenant: kt}
	owner := DeadLetterOwner{ID: 9, Stream: 3, Kind: catalog.KindConsumer, Name: "public.c"}

	cases := []struct {
		name string
		run  func(t *testing.T, tx *Tx) error
	}{
		{"Put", func(_ *testing.T, tx *Tx) error { return tx.Put([]byte("\x7fk"), []byte("v")) }},
		{"Delete", func(_ *testing.T, tx *Tx) error { return tx.Delete([]byte("\x7fk")) }},
		{"PutRow", func(_ *testing.T, tx *Tx) error {
			return tx.PutRow([]byte("\x7fr"), []byte("v"), fromRows{def: def})
		}},
		{"DeleteRow", func(_ *testing.T, tx *Tx) error {
			return tx.DeleteRow([]byte("\x7fr"), fromRows{def: def})
		}},
		{"PutOnCommit", func(_ *testing.T, tx *Tx) error {
			return tx.PutOnCommit([]byte("\x7fk"), []byte("1234"), func(time.Time) ([]byte, error) { return []byte("5678"), nil })
		}},
		{"SetBitmapBit", func(_ *testing.T, tx *Tx) error { return tx.SetBitmapBit(chunkKey, 1) }},
		{"ClearBitmapBit", func(_ *testing.T, tx *Tx) error { return tx.ClearBitmapBit(chunkKey, 1) }},
		{"Record", func(_ *testing.T, tx *Tx) error {
			return tx.Record(commitrequest.Mark{Key: []byte("\x05\x00k"), Value: commitrequest.LeaderTime}, nil)
		}},
		{"TakeNumber", func(_ *testing.T, tx *Tx) error {
			_, err := tx.TakeNumber(autoMark, 100)
			return err
		}},
		{"RaiseOnCommit", func(_ *testing.T, tx *Tx) error { return tx.RaiseOnCommit(autoMark, 100, 5) }},
		{"TakeRowID", func(_ *testing.T, tx *Tx) error {
			_, err := tx.TakeRowID(7, keyspace.NoTenant())
			return err
		}},
		{"Emit", func(_ *testing.T, tx *Tx) error {
			_, err := tx.Emit(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{}, commitrequest.Schedule{}, 1)
			return err
		}},
		{"Trigger", func(_ *testing.T, tx *Tx) error {
			_, err := tx.Trigger(3, "public.sch", qualifiedIdent("public.sch"), logentry.StreamEvent{HasTick: true}, false, 1)
			return err
		}},
		{"EmitAsync", func(_ *testing.T, tx *Tx) error {
			_, err := tx.EmitAsync(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), nameIdent("schema", "public"), nameIdent("object", "s"), kt, logentry.StreamEvent{Payload: logentry.NewEventBytes([]byte("p"))})
			return err
		}},
		{"Cancel", func(_ *testing.T, tx *Tx) error {
			target, err := commitrequest.NewReceiptTarget(commitrequest.ReceiptObjectStream, qualifiedIdent("public.s"))
			if err != nil {
				return err
			}
			return tx.Cancel(receipt, target)
		}},
		{"Settle", func(_ *testing.T, tx *Tx) error {
			return tx.Settle(commitrequest.ConsumerSettle{Stream: 3, Consumer: 9, Tenant: kt, EventID: [16]byte{1}, SeekEpoch: 1, Token: 1, Action: commitrequest.SettleAck})
		}},
		{"InsertDeadLetter", func(_ *testing.T, tx *Tx) error {
			_, err := tx.InsertDeadLetter(owner, commitrequest.ConsumerInsertDLQ{Stream: 3, Consumer: 9, Event: logentry.StreamEvent{HasTenant: true, TenantTypeID: typestest.TenantTypeID, Tenant: "acme"}})
			return err
		}},
		{"DeadLetterTake.Take", func(t *testing.T, tx *Tx) error {
			take, err := tx.TakeDeadLetters(owner, true)
			if err != nil {
				t.Fatalf("TakeDeadLetters: %v", err)
			}
			return take.Take(commitrequest.DeadLetter{EventID: [16]byte{1}})
		}},
		{"Seek", func(_ *testing.T, tx *Tx) error {
			return tx.Seek(commitrequest.ConsumerSeek{Stream: 3, Consumer: 9, Tenant: kt, To: commitrequest.SeekSeq, Seq: 1}, "public.c", qualifiedIdent("public.c"))
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx := fullTx(t)
			err := tc.run(t, tx)
			wantTxTooLarge(t, tc.name, err, "writes")
			wantReason(t, tc.name+" CheckLive", tx.CheckLive(), reasons.TxTooLarge)
			if tx.acct.Writes() != account.WritesMax {
				t.Errorf("%s changed Writes from %d to %d", tc.name, account.WritesMax, tx.acct.Writes())
			}
			if len(tx.events.ops) != 0 || len(tx.events.outbox) != 0 || len(tx.events.names.named) != 0 || len(tx.events.names.canceled) != 0 || len(tx.events.dlq.events) != 0 {
				t.Errorf("%s buffered partial event state: %+v", tc.name, tx.events)
			}
			if len(tx.writes.writes) != 1 || len(tx.writes.bitmaps) != 0 || len(tx.writes.deletes) != 0 || len(tx.writes.stamps) != 0 {
				t.Errorf("%s buffered partial kv state: writes=%d bitmaps=%d deletes=%d stamps=%d", tc.name, len(tx.writes.writes), len(tx.writes.bitmaps), len(tx.writes.deletes), len(tx.writes.stamps))
			}
			if len(tx.alloc.counterOrder) != 0 {
				t.Errorf("%s buffered %d counters", tc.name, len(tx.alloc.counterOrder))
			}
			if _, ok := tx.idem.mark.Get(); ok {
				t.Errorf("%s buffered idempotency mark", tc.name)
			}
			recount(t, tc.name, tx)
		})
	}
}

func TestDeleteRangeAndDeleteRangesAtWritesMaxAndAfterFailure(t *testing.T) {
	cases := []struct {
		name string
		run  func(*Tx) error
	}{
		{"DeleteRange", func(tx *Tx) error {
			return tx.DeleteRange([]byte("\x7fa"), opt.Some([]byte("\x7fb")))
		}},
		{"DeleteRanges", func(tx *Tx) error {
			return tx.DeleteRanges(fixedRanges{{Start: []byte("\x7fa"), End: []byte("\x7fb")}})
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name+"/at-limit", func(t *testing.T) {
			tx := fullTx(t)
			if err := tc.run(tx); err != nil {
				t.Fatalf("%s at WritesMax = %v, want nil", tc.name, err)
			}
			if tx.acct.Writes() != account.WritesMax {
				t.Errorf("%s changed Writes from %d to %d", tc.name, account.WritesMax, tx.acct.Writes())
			}
			if len(tx.writes.deletes) != 1 {
				t.Errorf("%s recorded %d deletes, want 1", tc.name, len(tx.writes.deletes))
			}
			recount(t, tc.name, tx)
		})
		t.Run(tc.name+"/after-failure", func(t *testing.T) {
			tx := fullTx(t)
			wantTxTooLarge(t, "overflow put", tx.Put([]byte("x"), []byte("1")), "writes")
			wantTxTooLarge(t, tc.name, tc.run(tx), "writes")
			if tx.acct.Writes() != account.WritesMax {
				t.Errorf("%s changed Writes from %d to %d", tc.name, account.WritesMax, tx.acct.Writes())
			}
			if len(tx.writes.deletes) != 0 {
				t.Errorf("%s recorded %d deletes after failure, want 0", tc.name, len(tx.writes.deletes))
			}
			recount(t, tc.name, tx)
		})
	}
}
