package delivery

import (
	"context"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// ExtensionKind is the kind of deadline that Extend extends.
type ExtensionKind uint8

// The kinds of extensions of Extend.
const (
	// DeliveryExtension is the deadline of a delivery in progress of a
	// Consumer, a Queue, or a Schedule.
	DeliveryExtension ExtensionKind = iota + 1
	// ScheduledExtension is the visible_at of a VISIBLE AFTER event of a Stream
	// or a Queue.
	ScheduledExtension
)

// Extension is one deadline extension that Extend performs.
type Extension struct {
	Kind ExtensionKind
	// Target is the name of the Consumer, the Queue, or the Schedule of the
	// delivery, or of the Stream or the Queue of the scheduled event: a name
	// with its namespace, or a name in the namespace public.
	Target string
	// Tenant is the partition of the request: a tenant of a target with
	// TENANT KEY, or the zero Key for a global target.
	Tenant  tenant.Key
	Receipt string
}

// Extend extends the deadline named by l in one entry of the shard of its
// tenant, or of the Global Shard for no tenant: the deadline of a delivery
// moves to ack_wait after the leader time of the entry, and the visible_at of
// a scheduled event to the period of its VISIBLE AFTER after it. The shards
// first catch up with the catalog of Meta, and at least with the catalog
// version minCatalog.
//
// It checks the target before the receipt: a name that no object of the
// kinds of the extension has fails with OBJECT_NOT_FOUND, and a tenant that is
// not in the partition of the events of the target with INVALID_REQUEST.
// A fenced tenant fails with TENANT_FENCED, both before the receipt and at
// the commit. Then a receipt of another partition fails with
// TENANT_MISMATCH, and a receipt that does not decode, of the other kind of
// extension, of another object, or of a deadline that is no longer active with
// RECEIPT_INVALID.
func (s *Service) Extend(ctx context.Context, l Extension, minCatalog LSN, cap auth.ExtendCap) error {
	if err := cap.CheckTenant(l.Tenant); err != nil {
		return err
	}
	isLoopback := cap.Principal().IsLoopback()
	if isLoopback && s.shards.AuthEnabled() {
		return dberr.Internal(errors.New("loopback ExtendCap used while authentication is enabled"))
	}
	if !s.shards.Ready() {
		return dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
	}
	if err := s.shards.CatchUpCatalog(ctx, minCatalog); err != nil {
		return err
	}
	notFound, kinds, receiptKind := catalog.KindConsumer, []catalog.ObjectKind{catalog.KindConsumer, catalog.KindQueue, catalog.KindSchedule}, streamkey.ReceiptDelivery
	if l.Kind == ScheduledExtension {
		notFound, kinds, receiptKind = catalog.KindStream, []catalog.ObjectKind{catalog.KindStream, catalog.KindQueue}, streamkey.ReceiptScheduled
	}
	t, err := s.eventTarget(l.Target, notFound, kinds...)
	if err != nil {
		return err
	}
	rk, ok := t.kind.ReceiptKind()
	if !ok {
		return dberr.Internal(fmt.Errorf("extend target has non-receipt object kind %s", t.kind))
	}
	target, err := commitrequest.NewReceiptTarget(rk, t.qualified)
	if err != nil {
		return dberr.Internal(err)
	}
	var lp auth.LivePrincipal
	if !isLoopback {
		lp, err = s.verifyLive(cap.Principal())
		if err != nil {
			return err
		}
		if err := requireUnboundForGlobal(lp, t.schema.HasTenant()); err != nil {
			return err
		}
	}
	if err := t.checkPartition(l.Tenant, dberr.Sprintf("ExtendRequest")); err != nil {
		return err
	}
	if !isLoopback {
		if err := authorizeExtend(lp, l.Kind, t, l.Tenant); err != nil {
			return err
		}
	}
	shID, err := s.partitionShard(l.Tenant)
	if err != nil {
		return err
	}
	if err := s.shards.CatchUpCatalog(ctx, minCatalog, shID); err != nil {
		return err
	}
	id, has := l.Tenant.Get()
	tn := keyspace.NoTenant()
	if has {
		tn = keyspace.ForTenant(l.Tenant.TypeID(), id)
		fenceOpt, err := s.shards.LookupTenantFence(tn.TypeID(), id)
		if err != nil {
			return err
		}
		if fenceID, fenced := fenceOpt.Get(); fenced {
			return s.shards.TenantFenced(l.Tenant, fenceID)
		}
	}
	r, ok := settleReceipt(l.Receipt)
	if !ok {
		return receiptInvalid(target)
	}
	rid, rhas := r.Tenant.ID()
	if rhas != has || rid != id || (has && r.Tenant.TypeID() != tn.TypeID()) {
		return dberr.New(reasons.TenantMismatch, "the receipt names an event of another partition than the field tenant of the request; send the tenant of the event")
	}
	if r.Kind != receiptKind || catalog.ObjectID(r.ObjectID) != t.id {
		return receiptInvalid(target)
	}
	var op commitrequest.StreamOp
	switch l.Kind {
	case ScheduledExtension:
		op = commitrequest.StreamExtend{
			Stream: r.ObjectID, Tenant: r.Tenant, EventID: r.EventID, Token: r.Token.Raw(),
			LatestMicros: latestTimestampMicros, Target: target,
		}
	case DeliveryExtension:
		streamOpt, err := s.shards.ConsumerStream(shID, r.ObjectID)
		if err != nil {
			return err
		}
		stream, ok := streamOpt.Get()
		if !ok {
			return receiptInvalid(target)
		}
		op = commitrequest.ConsumerSettle{
			Stream: stream, Consumer: r.ObjectID, Tenant: r.Tenant, EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(),
			Action: commitrequest.SettleExtend, LatestMicros: latestTimestampMicros, Target: target,
		}
	default:
		return fmt.Errorf("an extension has the kind %d, which has no meaning", l.Kind)
	}
	if s.onClientWrite != nil {
		if err := s.onClientWrite(); err != nil {
			return err
		}
	}
	fullAtSend := s.diskFull()
	_, err = s.shards.Commit(ctx, shID, op, tn, commitrequest.DiskFullAdmitClient)
	if rejected, ok := errors.AsType[*commitrequest.FenceRejected](err); ok && rejected.Fenced {
		return s.shards.TenantFenced(l.Tenant, rejected.FenceID)
	}
	if err == nil && fullAtSend {
		testport.Scene(testport.DiskFullReclaimAdmitted)
	}
	return err
}

// settleReceipt reads the receipt s of a deadline extension. ok is false when
// s is no receipt of an event that the DB could have issued: it does not
// decode, it names the object 0, or its tenant ID breaks the rule of tenant
// IDs. A receipt of the DB has the right checksum, so a receipt that a client
// built can pass the decode with such parts, and the request fails on them.
func settleReceipt(s string) (r streamkey.Receipt, ok bool) {
	r, err := streamkey.DecodeReceipt(s)
	if err != nil || r.ObjectID == 0 {
		return streamkey.Receipt{}, false
	}
	if id, has := r.Tenant.ID(); has {
		if _, err := tenant.Parse(r.Tenant.TypeID(), id, "the tenant of the receipt"); err != nil {
			return streamkey.Receipt{}, false
		}
	}
	if _, err := streamkey.EncodeStreamTenantPart(r.Tenant); err != nil {
		return streamkey.Receipt{}, false
	}
	return r, true
}

func receiptInvalid(target commitrequest.ReceiptTarget) error {
	return target.ReceiptInvalid(dberr.Const("the receipt names no delivery in progress and no scheduled event of the target that the request can extend"))
}
