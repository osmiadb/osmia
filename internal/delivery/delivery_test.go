package delivery

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

const (
	fakeMetaShard   ids.ShardID = "meta"
	fakeGlobalShard ids.ShardID = "global"
	fakeTenantShard ids.ShardID = "shard_1"

	fakeNSID       catalog.ObjectID = 1
	fakeTenantType ids.TenantTypeID = 2
	fakeStreamID   catalog.ObjectID = 10
	fakeConsumerID catalog.ObjectID = 20
	fakeSchedID    catalog.ObjectID = 30
	fakeTenStream  catalog.ObjectID = 40
	fakeTenCons    catalog.ObjectID = 50
)

type fakeMetaView struct {
	data map[string][]byte
	ver  logentry.LSN
}

func (v *fakeMetaView) Get(key []byte) ([]byte, bool, error) {
	b, ok := v.data[string(key)]
	return b, ok, nil
}
func (v *fakeMetaView) CatalogVersion() logentry.LSN { return v.ver }
func (v *fakeMetaView) Close() error                 { return nil }

type fakeShardView struct {
	events      map[logentry.StreamID]map[uint64][]byte
	typeName    map[ids.TenantTypeID]string
	columns     map[logentry.StreamID][]catalog.Column
	streamErrFn func(stream logentry.StreamID, pos uint64) error
	onClose     func()
}

func (v *fakeShardView) StreamEvent(stream logentry.StreamID, pos uint64) (opt.Val[[]byte], error) {
	if v.streamErrFn != nil {
		if err := v.streamErrFn(stream, pos); err != nil {
			return opt.None[[]byte](), err
		}
	}
	raw, ok := v.events[stream][pos]
	if !ok {
		return opt.None[[]byte](), nil
	}
	return opt.Some(raw), nil
}

func (v *fakeShardView) TenantTypeName(id ids.TenantTypeID) (string, bool) {
	name, ok := v.typeName[id]
	return name, ok
}

func (v *fakeShardView) StreamColumns(id logentry.StreamID) ([]catalog.Column, bool) {
	cols, ok := v.columns[id]
	return cols, ok
}

func (v *fakeShardView) Close() error {
	if v.onClose != nil {
		v.onClose()
	}
	return nil
}

type fakeShards struct {
	mu          sync.Mutex
	ready       bool
	metaVer     logentry.LSN
	metaKV      map[string][]byte
	events      map[logentry.StreamID]map[uint64][]byte
	columns     map[logentry.StreamID][]catalog.Column
	typeNames   map[ids.TenantTypeID]string
	consStreams map[ids.ObjectID]logentry.StreamID
	leadingErr  map[ids.ShardID]error
	fenced      map[string][16]byte
	streamErrFn func(stream logentry.StreamID, pos uint64) error
	viewsClosed int
	commitFn    func(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, tn keyspace.Tenant) (commitrequest.Answer, error)
}

func newFakeShards(t *testing.T) *fakeShards {
	t.Helper()
	f := &fakeShards{
		ready:       true,
		metaVer:     1,
		metaKV:      map[string][]byte{},
		events:      map[logentry.StreamID]map[uint64][]byte{},
		columns:     map[logentry.StreamID][]catalog.Column{},
		typeNames:   map[ids.TenantTypeID]string{fakeTenantType: "public.tk"},
		consStreams: map[ids.ObjectID]logentry.StreamID{},
		leadingErr:  map[ids.ShardID]error{},
		fenced:      map[string][16]byte{},
	}
	f.putName(t, catalog.NoNamespace, catalog.PublicName, fakeNSID, catalog.KindNamespace)
	streamCols := []catalog.Column{{ID: 1, Name: "payload", Type: types.Of(types.Bytes)}}
	s := catalog.NewStream(fakeStreamID)
	s.Schema = catalog.EventSchema{Columns: streamCols, MaxColumnID: 1}
	policy := catalog.DeliveryPolicy{AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000}
	tenLimits := catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)}
	c := &catalog.Consumer{ID: fakeConsumerID, Stream: fakeStreamID, StreamSchema: catalog.PublicName, StreamName: "s", StartAt: catalog.StartLatest, DeliveryPolicy: policy, TenantDeliveryLimits: tenLimits}
	schedPolicy := policy
	schedPolicy.MaxInflight = opt.Some[uint64](1)
	sc := &catalog.Schedule{ID: fakeSchedID, Cron: "* * * * *", TimeZone: "UTC", MaxSizeBytes: 64 << 20, Anchor: catalog.StampAt(ids.EpochMicros(1)), DeliveryPolicy: schedPolicy}
	f.putObject(t, fakeStreamID, "s", s)
	f.putObject(t, fakeConsumerID, "c", c)
	f.putObject(t, fakeSchedID, "sc", sc)
	f.columns[fakeStreamID] = streamCols
	f.consStreams[fakeConsumerID] = fakeStreamID
	f.consStreams[fakeSchedID] = fakeSchedID

	ws := types.NominalOf(types.NominalTarget{ID: uint64(fakeTenantType), Schema: catalog.PublicName, Name: "tk", IsTenant: true}, types.Of(types.String))
	ts := catalog.NewStream(fakeTenStream)
	ts.Schema = catalog.EventSchema{
		Columns:      []catalog.Column{{ID: 1, Name: "tn", Type: ws}, {ID: 2, Name: "payload", Type: types.Of(types.Bytes)}},
		MaxColumnID:  2,
		TenantColumn: 1,
		TenantType:   fakeTenantType,
	}
	tc := &catalog.Consumer{ID: fakeTenCons, Stream: fakeTenStream, StreamSchema: catalog.PublicName, StreamName: "ts", StartAt: catalog.StartLatest, DeliveryPolicy: policy, TenantDeliveryLimits: tenLimits}
	f.putObject(t, fakeTenStream, "ts", ts)
	f.putObject(t, fakeTenCons, "tc", tc)
	f.columns[fakeTenStream] = ts.Schema.Columns
	f.consStreams[fakeTenCons] = fakeTenStream
	return f
}

func (f *fakeShards) putName(t *testing.T, ns catalog.ObjectID, name string, id catalog.ObjectID, kind catalog.ObjectKind) {
	t.Helper()
	val, err := catalog.EncodeNameTarget(catalog.NameTarget{ID: id, Kind: kind})
	if err != nil {
		t.Fatal(err)
	}
	f.metaKV[string(catalog.NameKey(ns, name))] = val
}

func (f *fakeShards) putObject(t *testing.T, id catalog.ObjectID, name string, desc catalog.Descriptor) {
	t.Helper()
	f.putName(t, fakeNSID, name, id, desc.Object().Kind)
	val, err := catalog.EncodeDescriptor(desc)
	if err != nil {
		t.Fatal(err)
	}
	f.metaKV[string(catalog.DescriptorKey(id))] = val
}

func (f *fakeShards) Ready() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ready
}
func (f *fakeShards) MetaShard() ids.ShardID   { return fakeMetaShard }
func (f *fakeShards) GlobalShard() ids.ShardID { return fakeGlobalShard }
func (f *fakeShards) DataShards() []ids.ShardID {
	return []ids.ShardID{fakeGlobalShard, fakeTenantShard}
}
func (f *fakeShards) CatchUpCatalog(context.Context, logentry.LSN, ...ids.ShardID) error { return nil }
func (f *fakeShards) ShardForTenant(ids.TenantTypeID, string) (ids.ShardID, error) {
	return fakeTenantShard, nil
}
func (f *fakeShards) Leading(shardID ids.ShardID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.leadingErr[shardID]
}
func (f *fakeShards) MetaCatalogVersion() logentry.LSN {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.metaVer
}
func (f *fakeShards) OpenMetaView() (MetaView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := make(map[string][]byte, len(f.metaKV))
	for k, v := range f.metaKV {
		cp[k] = v
	}
	return &fakeMetaView{data: cp, ver: f.metaVer}, nil
}
func (f *fakeShards) OpenShardView(ids.ShardID) (ShardView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return &fakeShardView{
		events:      f.events,
		typeName:    f.typeNames,
		columns:     f.columns,
		streamErrFn: f.streamErrFn,
		onClose: func() {
			f.mu.Lock()
			f.viewsClosed++
			f.mu.Unlock()
		},
	}, nil
}
func (f *fakeShards) ConsumerStream(_ ids.ShardID, id ids.ObjectID) (opt.Val[logentry.StreamID], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, ok := f.consStreams[id]
	if !ok {
		return opt.None[logentry.StreamID](), nil
	}
	return opt.Some(st), nil
}
func (f *fakeShards) WaitApplied(context.Context, ids.ShardID, logentry.LSN) error { return nil }
func (f *fakeShards) Commit(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, tn keyspace.Tenant) (commitrequest.Answer, error) {
	f.mu.Lock()
	fn := f.commitFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, shardID, op, tn)
	}
	return commitrequest.Answer{Kind: commitrequest.Committed}, nil
}
func (f *fakeShards) LookupTenantFence(_ ids.TenantTypeID, tenantID string) (opt.Val[[16]byte], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fid, ok := f.fenced[tenantID]
	if !ok {
		return opt.None[[16]byte](), nil
	}
	return opt.Some(fid), nil
}
func (f *fakeShards) TenantFenced(tenant.Key, [16]byte) error {
	return dberr.New(reasons.TenantFenced, "tenant is fenced")
}

func reasonOf(err error) reasons.Error {
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return e.Reason()
	}
	return reasons.Error{}
}

func fakeTenantKey(t *testing.T, id string) tenant.Key {
	t.Helper()
	k, err := tenant.Parse(uint64(fakeTenantType), id, "test tenant")
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func encodeTestEvent(t *testing.T, cols []catalog.Column, payload []byte, tick bool) []byte {
	t.Helper()
	var vals []types.Value
	if payload != nil {
		vals = []types.Value{types.BytesValue(string(payload))}
	}
	var buf []byte
	var err error
	if len(cols) > 0 {
		buf, err = access.EncodeEventColumns(cols, vals)
		if err != nil {
			t.Fatal(err)
		}
	}
	ev := logentry.StreamEvent{
		EventID:     [16]byte{1, 2, 3},
		Payload:     logentry.NewEventBytes(buf),
		HasTick:     tick,
		ScheduledAt: 1_000_000,
		Trigger:     TickManual,
	}
	raw, err := logentry.EncodeStreamEvent(ev)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestDeliveryDecodesAndSkipsMissingEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := newFakeShards(t)
		fs.events[fakeStreamID] = map[uint64][]byte{
			2: encodeTestEvent(t, fs.columns[fakeStreamID], []byte("ok"), false),
		}
		delivered := false
		fs.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant) (commitrequest.Answer, error) {
			if shardID != fakeGlobalShard || delivered {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			delivered = true
			return commitrequest.Answer{
				Kind: commitrequest.Committed,
				LSN:  1,
				Deliveries: []commitrequest.Delivery{
					{Stream: fakeStreamID, Pos: 1, Seq: 1, Receipt: "gone", EventID: [16]byte{1}},
					{Stream: fakeStreamID, Pos: 2, Seq: 2, Receipt: "live", EventID: [16]byte{2}, DeliverCount: 1, AckWaitMicros: 5_000_000, OrderingKey: opt.Some("k1")},
				},
			}, nil
		}
		ex := backgroundtest.New(t, clock.Real{})
		svc := New(Config{Shards: fs, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		defer func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}()
		w, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(2); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := w.Queued(); got != 1 {
			t.Fatalf("Queued = %d, want 1 (missing event skipped)", got)
		}
		d, err := w.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if d.Receipt != "live" || d.OrderingKey != "k1" || d.AckWait != 5*time.Second || len(d.Values) != 1 || string(d.Values[0].AsBytes()) != "ok" {
			t.Fatalf("unexpected delivery: %+v", d)
		}
	})
}

func TestWorkerDetachBetweenCommitAndGive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := newFakeShards(t)
		fs.events[fakeStreamID] = map[uint64][]byte{
			1: encodeTestEvent(t, fs.columns[fakeStreamID], []byte("ev"), false),
		}
		ex := backgroundtest.New(t, clock.Real{})
		svc := New(Config{Shards: fs, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		defer func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}()
		w, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		detached, last := false, false
		fs.commitFn = func(_ context.Context, shardID ids.ShardID, _ commitrequest.StreamOp, _ keyspace.Tenant) (commitrequest.Answer, error) {
			if shardID != fakeGlobalShard || detached {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			detached = true
			last = w.detach()
			return commitrequest.Answer{
				Kind:       commitrequest.Committed,
				LSN:        1,
				Deliveries: []commitrequest.Delivery{{Stream: fakeStreamID, Pos: 1, Seq: 1, Receipt: "r1", EventID: [16]byte{1}}},
			}, nil
		}
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if !detached || !last {
			t.Fatalf("detached=%v last=%v, want true, true", detached, last)
		}
		if err := w.sub.closeDispatcher(); err != nil {
			t.Fatal(err)
		}
		if got := w.Queued(); got != 0 || !w.Closed() {
			t.Fatalf("queued=%d closed=%v, want 0, true", got, w.Closed())
		}
		if got := svc.SubscriptionCount(); got != 0 {
			t.Fatalf("SubscriptionCount=%d, want 0", got)
		}
	})
}

func TestExtendChecksOrderAndReceipts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := newFakeShards(t)
		ex := backgroundtest.New(t, clock.Real{})
		svc := New(Config{Shards: fs, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		defer func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}()

		fs.ready = false
		if err := svc.Extend(t.Context(), Lease{Kind: LeaseDelivery, Target: "c", Receipt: "x"}, 0); reasonOf(err) != reasons.LeaderUnavailable {
			t.Fatalf("not ready: got %v, want LEADER_UNAVAILABLE", err)
		}
		fs.ready = true

		if err := svc.Extend(t.Context(), Lease{Kind: LeaseDelivery, Target: "missing", Receipt: "x"}, 0); reasonOf(err) != reasons.ObjectNotFound {
			t.Fatalf("missing target: got %v, want OBJECT_NOT_FOUND", err)
		}
		tnA := fakeTenantKey(t, "a")
		if err := svc.Extend(t.Context(), Lease{Kind: LeaseDelivery, Target: "c", Tenant: tnA, Receipt: "x"}, 0); reasonOf(err) != reasons.InvalidRequest {
			t.Fatalf("partition mismatch: got %v, want INVALID_REQUEST", err)
		}

		// Fenced tenant fails before inspecting receipt.
		fs.fenced["a"] = [16]byte{7}
		if err := svc.Extend(t.Context(), Lease{Kind: LeaseDelivery, Target: "tc", Tenant: tnA, Receipt: "invalid"}, 0); reasonOf(err) != reasons.TenantFenced {
			t.Fatalf("fenced before receipt: got %v, want TENANT_FENCED", err)
		}
		delete(fs.fenced, "a")

		validDelivery, err := streamkey.EncodeReceipt(streamkey.Receipt{
			Kind: streamkey.ReceiptDelivery, ObjectID: fakeTenCons, Tenant: keyspace.ForTenant(fakeTenantType, "a"), EventID: [16]byte{1}, Token: streamkey.NewReceiptToken(1),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := svc.Extend(t.Context(), Lease{Kind: LeaseDelivery, Target: "tc", Tenant: tnA, Receipt: "not-a-receipt"}, 0); reasonOf(err) != reasons.ReceiptInvalid {
			t.Fatalf("bad receipt: got %v, want RECEIPT_INVALID", err)
		}
		if err := svc.Extend(t.Context(), Lease{Kind: LeaseDelivery, Target: "tc", Tenant: fakeTenantKey(t, "b"), Receipt: validDelivery}, 0); reasonOf(err) != reasons.TenantMismatch {
			t.Fatalf("tenant mismatch: got %v, want TENANT_MISMATCH", err)
		}
		if err := svc.Extend(t.Context(), Lease{Kind: LeaseScheduled, Target: "ts", Tenant: tnA, Receipt: validDelivery}, 0); reasonOf(err) != reasons.ReceiptInvalid {
			t.Fatalf("wrong kind: got %v, want RECEIPT_INVALID", err)
		}
		if err := svc.Extend(t.Context(), Lease{Kind: LeaseDelivery, Target: "tc", Tenant: tnA, Receipt: validDelivery}, 0); err != nil {
			t.Fatalf("valid delivery extend: %v", err)
		}
		// Fenced at commit time.
		fs.commitFn = func(context.Context, ids.ShardID, commitrequest.StreamOp, keyspace.Tenant) (commitrequest.Answer, error) {
			return commitrequest.Answer{}, &commitrequest.FenceRejected{Fenced: true, FenceID: [16]byte{9}}
		}
		if err := svc.Extend(t.Context(), Lease{Kind: LeaseDelivery, Target: "tc", Tenant: tnA, Receipt: validDelivery}, 0); reasonOf(err) != reasons.TenantFenced {
			t.Fatalf("fenced at commit: got %v, want TENANT_FENCED", err)
		}
		// Invalid zero object ID passes decode but settleReceipt rejects it.
		zeroObj, err := streamkey.EncodeReceipt(streamkey.Receipt{Kind: streamkey.ReceiptDelivery, ObjectID: 0})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := settleReceipt(zeroObj); ok {
			t.Fatal("settleReceipt accepted object ID 0")
		}
	})
}

func TestDetachDropStopAndCreditOverflow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := newFakeShards(t)
		ex := backgroundtest.New(t, clock.Real{})
		svc := New(Config{Shards: fs, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		w, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.AddCredits(math.MaxUint64); err != nil {
			t.Fatal(err)
		}
		if err := w.AddCredits(1); reasonOf(err) != reasons.InvalidRequest {
			t.Fatalf("credit overflow: got %v, want INVALID_REQUEST", err)
		}
		gone, err := svc.DetachMissing(func(ids.ObjectID) (bool, error) { return false, nil })
		if err != nil {
			t.Fatal(err)
		}
		if err := CloseDispatchers(gone); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Next(t.Context()); reasonOf(err) != reasons.ObjectNotFound {
			t.Fatalf("after DetachMissing: got %v, want OBJECT_NOT_FOUND", err)
		}
		if err := svc.Stop(); err != nil {
			t.Fatal(err)
		}
		w2, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if !w2.Closed() {
			t.Fatal("worker attached after Stop was not closed")
		}
	})
}

func TestDeliveryStreamEventErrorAbortsAndDetaches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		streamErr := errors.New("stream event read failed")
		fs := newFakeShards(t)
		fs.events[fakeStreamID] = map[uint64][]byte{
			2: encodeTestEvent(t, fs.columns[fakeStreamID], []byte("after"), false),
		}
		fs.streamErrFn = func(stream logentry.StreamID, pos uint64) error {
			if stream == fakeStreamID && pos == 1 {
				return streamErr
			}
			return nil
		}
		var commitMu sync.Mutex
		delivered := false
		fs.commitFn = func(_ context.Context, shardID ids.ShardID, _ commitrequest.StreamOp, _ keyspace.Tenant) (commitrequest.Answer, error) {
			commitMu.Lock()
			defer commitMu.Unlock()
			if shardID != fakeGlobalShard || delivered {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			delivered = true
			return commitrequest.Answer{
				Kind: commitrequest.Committed,
				LSN:  1,
				Deliveries: []commitrequest.Delivery{
					{Stream: fakeStreamID, Pos: 1, Seq: 1, Receipt: "fail", EventID: [16]byte{1}},
					{Stream: fakeStreamID, Pos: 2, Seq: 2, Receipt: "live", EventID: [16]byte{2}},
				},
			}, nil
		}
		var stopMu sync.Mutex
		var stopErr error
		ex := backgroundtest.New(t, clock.Real{})
		svc := New(Config{
			Shards:   fs,
			Executor: ex,
			StopOnFailure: func(err error) {
				stopMu.Lock()
				stopErr = err
				stopMu.Unlock()
			},
		})
		defer func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}()
		w, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(2); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := w.Queued(); got != 0 {
			t.Fatalf("Queued = %d, want 0 (StreamEvent error must abort, not skip)", got)
		}
		if !w.Closed() {
			t.Fatal("worker was not detached after StreamEvent error")
		}
		fs.mu.Lock()
		closed := fs.viewsClosed
		fs.mu.Unlock()
		if closed != 1 {
			t.Fatalf("viewsClosed = %d, want 1", closed)
		}
		stopMu.Lock()
		gotStopErr := stopErr
		stopMu.Unlock()
		if !errors.Is(gotStopErr, streamErr) {
			t.Fatalf("StopOnFailure err = %v, want %v", gotStopErr, streamErr)
		}
	})
}

type failOpenMetaShards struct {
	fakeShards
	opened int
}

func (f *failOpenMetaShards) OpenMetaView() (MetaView, error) {
	f.opened++
	return nil, errors.New("OpenMetaView must not be called for invalid target name")
}

func TestEventTargetRejectsInvalidNameWithoutMetaView(t *testing.T) {
	sh := &failOpenMetaShards{}
	svc := New(Config{Shards: sh})
	for _, bad := range []string{"", "BadUpper", "public.BadUpper", "a.b.c", "1bad"} {
		_, err := svc.eventTarget(bad, catalog.KindConsumer, catalog.KindConsumer, catalog.KindQueue, catalog.KindSchedule)
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.ObjectNotFound {
			t.Fatalf("eventTarget(%q) = %v, want OBJECT_NOT_FOUND", bad, err)
		}
		if _, has := de.Value(reasons.MetadataObjectName); has {
			t.Errorf("eventTarget(%q) unexpectedly set objectName metadata", bad)
		}
		if de.Error() != "the consumer name is invalid" {
			t.Errorf("eventTarget(%q) message = %q, want \"the consumer name is invalid\"", bad, de.Error())
		}
	}
	if sh.opened != 0 {
		t.Errorf("OpenMetaView called %d times, want 0", sh.opened)
	}
}
