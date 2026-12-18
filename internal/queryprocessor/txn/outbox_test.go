package txn

import (
	"bytes"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// outboxGroupLimit is the limit of a group in the tests of the limits of
// the outbox, with the limits of a sender in the same ratio as the limits
// of the release build.
const outboxGroupLimit = 1 << 10

// outboxTestLimits are the limits of the outbox in the tests of its limits.
var outboxTestLimits = commitrequest.OutboxLimits{Group: outboxGroupLimit, Sender: 4 * outboxGroupLimit, Global: 16 * outboxGroupLimit}

// outboxHeld returns the keys and the values of a snapshot whose outbox
// holds bytes in the group g, and sender bytes in all the groups of its
// sender.
func outboxHeld(t *testing.T, g outboxkey.OutboxGroup, bytes, sender uint64) []string {
	t.Helper()
	groupKey, err := outboxkey.OutboxGroupKey(g)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := outboxkey.EncodeOutboxGroupMeta(outboxkey.OutboxGroupMeta{PendingCount: 1, PendingBytes: bytes, TargetKind: outboxkey.OutboxTargetStream, TargetSchema: "public", TargetName: "s"})
	if err != nil {
		t.Fatal(err)
	}
	senderKey, err := outboxkey.OutboxSenderStatsKey(g.Src)
	if err != nil {
		t.Fatal(err)
	}
	stats := outboxkey.EncodeOutboxStats(outboxkey.OutboxStats{Count: 1, Bytes: sender})
	return []string{string(groupKey), string(meta), string(senderKey), string(stats)}
}

// emitAsyncOf emits an event of size bytes from tx to the receiver dst and
// the target Stream target, and returns the reason of its failure, or the
// zero Error.
func emitAsyncOf(t *testing.T, tx *Tx, dst keyspace.Tenant, target catalog.ObjectID, size int) reasons.Error {
	t.Helper()
	_, err := tx.EmitAsync(target, catalog.ObjectStream, "public.s", "public", "s", dst, logentry.StreamEvent{Payload: bytes.Repeat([]byte{'p'}, size)})
	if err == nil {
		return reasons.Error{}
	}
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		t.Fatalf("an EMIT ASYNC INTO of %d bytes to the target %d: %v", size, target, err)
	}
	if got, _ := e.Value(reasons.MetadataLimit); got != "outbox" {
		t.Errorf("the error %v has the limit %q, want outbox", err, got)
	}
	for _, f := range []reasons.MetadataField{reasons.MetadataObjectType, reasons.MetadataObjectName} {
		if got, ok := e.Value(f); ok {
			t.Errorf("the error %v names the object %q, want no object", err, got)
		}
	}
	return e.Reason()
}

// A sender tenant emits into a group up to the limit of the group, which
// counts the bytes that the outbox holds at the snapshot and the events of
// the transaction, and then into other groups up to the limit of the
// sender. Each limit fails with TENANT_QUOTA_EXCEEDED, an event that a
// limit refuses counts in neither, and the checks record no read.
func TestEmitAsyncOfATenantStopsAtTheLimitsOfItsGroupAndOfItself(t *testing.T) {
	src, err := tenant.Parse(typestest.TenantTypeID, "acme", "the sender")
	if err != nil {
		t.Fatal(err)
	}
	acme := KeyTenant(src)
	shop := keyspace.ForTenant(typestest.TenantTypeID+1, "shop")
	const full = 7
	held := outboxHeld(t, outboxkey.OutboxGroup{Src: acme, Dst: shop, Target: full}, outboxGroupLimit-128, outboxGroupLimit-128)
	tx := New(newSnapshot(3, held...), &counter{}, account.NewRequest(t.Context(), src, account.User))
	tx.outboxLimits = outboxTestLimits
	steps := []struct {
		dst    keyspace.Tenant
		target catalog.ObjectID
		size   int
		want   reasons.Error
	}{
		{shop, full, 64, reasons.Error{}},
		{shop, full, 65, reasons.TenantQuotaExceeded},
		{shop, full, 64, reasons.Error{}},
		{shop, full, 64, reasons.TenantQuotaExceeded},
		{shop, full + 1, outboxGroupLimit - 64, reasons.Error{}},
		{shop, full + 2, outboxGroupLimit - 64, reasons.Error{}},
		{keyspace.NoTenant(), full, outboxGroupLimit - 64, reasons.Error{}},
		{shop, full + 3, 3*64 + 1, reasons.TenantQuotaExceeded},
		{shop, full + 3, 3 * 64, reasons.Error{}},
		{shop, full + 4, 64, reasons.TenantQuotaExceeded},
	}
	for i, s := range steps {
		if got := emitAsyncOf(t, tx, s.dst, s.target, s.size); got != s.want {
			t.Fatalf("the emit %d of %d bytes to the target %d failed with %v, want %v", i, s.size, s.target, got, s.want)
		}
	}
	if tx.Emits() != 6 {
		t.Errorf("the transaction has %d events, want the 6 within the limits", tx.Emits())
	}
	if reads := tx.Reads(); len(reads) != 0 {
		t.Errorf("the checks of the limits of the outbox recorded the reads %+v", reads)
	}
}

// The Global Shard emits into a group up to the limit of the group, with
// TENANT_QUOTA_EXCEEDED, and into other groups up to its own limit, with
// BUFFER_FULL.
func TestEmitAsyncOfTheGlobalShardStopsAtTheLimitsOfItsGroupAndOfItself(t *testing.T) {
	none := keyspace.NoTenant()
	const stalled = 7
	held := outboxHeld(t, outboxkey.OutboxGroup{Src: none, Dst: none, Target: stalled}, outboxGroupLimit, 15*outboxGroupLimit-64)
	tx := New(newSnapshot(3, held...), &counter{}, request(t))
	tx.outboxLimits = outboxTestLimits
	shop := keyspace.ForTenant(typestest.TenantTypeID+1, "shop")
	steps := []struct {
		dst    keyspace.Tenant
		target catalog.ObjectID
		size   int
		want   reasons.Error
	}{
		{none, stalled, 64, reasons.TenantQuotaExceeded},
		{none, stalled + 1, outboxGroupLimit, reasons.Error{}},
		{shop, stalled, 65, reasons.BufferFull},
		{shop, stalled, 64, reasons.Error{}},
		{shop, stalled + 1, 64, reasons.BufferFull},
	}
	for i, s := range steps {
		if got := emitAsyncOf(t, tx, s.dst, s.target, s.size); got != s.want {
			t.Fatalf("the emit %d of %d bytes to the target %d failed with %v, want %v", i, s.size, s.target, got, s.want)
		}
	}
	if reads := tx.Reads(); len(reads) != 0 {
		t.Errorf("the checks of the limits of the outbox recorded the reads %+v", reads)
	}
}

// The drain check of a PURGE TENANT counts an EMIT ASYNC INTO of the
// transaction among the events of the outbox of the tenant only when the
// tenant sends it: an event that the Global Shard sends to the tenant is no
// event that the tenant holds in its outbox.
func TestTheDrainCheckCountsTheEmitAsyncOfItsTenantAlone(t *testing.T) {
	acme, err := tenant.Parse(typestest.TenantTypeID, "acme", "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name   string
		sender tenant.Key
		want   reasons.Error
	}{
		{"the Global Shard", tenant.Key{}, reasons.Error{}},
		{"the tenant", acme, reasons.TenantNotDrained},
	} {
		tx := New(newSnapshot(3), &counter{}, account.NewRequest(t.Context(), c.sender, account.User))
		if got := emitAsyncOf(t, tx, KeyTenant(acme), 7, 8); got != (reasons.Error{}) {
			t.Fatalf("an EMIT ASYNC INTO from %s failed with %v", c.name, got)
		}
		err := tx.CheckDrained(acme)
		if c.want == (reasons.Error{}) {
			if err != nil {
				t.Errorf("the drain check of the tenant after an EMIT ASYNC INTO from %s: %v, want none", c.name, err)
			}
			continue
		}
		wantReason(t, "the drain check of the tenant after an EMIT ASYNC INTO from "+c.name, err, c.want)
	}
}
