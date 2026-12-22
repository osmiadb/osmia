package catsync

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func testConsumer(id, stream catalog.ObjectID, paused bool) *catalog.Consumer {
	c := &catalog.Consumer{
		ID: id, Stream: stream, StreamSchema: catalog.PublicName, StreamName: "s", Start: catalog.StartLatest{},
		DeliveryPolicy: catalog.DeliveryPolicy{
			AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000,
		},
		TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)},
	}
	if paused {
		c.PausedAt = opt.Some[ids.EpochMicros](1)
	}
	return c
}

func testQueue(id catalog.ObjectID, paused bool) *catalog.Queue {
	q := &catalog.Queue{
		ID:             id,
		Schema:         catalog.EventSchema{Columns: []catalog.Column{{ID: 1, Name: "p", Type: types.Of(types.Bytes)}}, MaxColumnID: 1},
		MaxSize:        opt.Some[uint64](catalog.StreamMaxSizeMinBytes),
		DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](16), AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000},
	}
	if paused {
		q.PausedAt = opt.Some[ids.EpochMicros](1)
	}
	return q
}

func testStream(id catalog.ObjectID) *catalog.Stream {
	s := catalog.NewStream(id)
	s.Schema = catalog.EventSchema{Columns: []catalog.Column{{ID: 1, Name: "p", Type: types.Of(types.Bytes)}}, MaxColumnID: 1}
	return s
}

func testSchedule(id catalog.ObjectID) *catalog.Schedule {
	return &catalog.Schedule{
		ID:             id,
		Cron:           "0 9 * * *",
		TimeZone:       "UTC",
		MaxSizeBytes:   64 << 20,
		PausedAt:       opt.Some[ids.EpochMicros](1),
		Anchor:         catalog.StampAt(ids.EpochMicros(1)),
		DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](1), AckWait: 300_000_000, MaxDeliver: 5, MaxDefer: 100, RetryDelayMin: 5_000_000, RetryDelayMax: 300_000_000},
	}
}

func TestThePutOfADefinitionIsNoWriteOfTheSync(t *testing.T) {
	def := catalog.NewTable(9)
	if _, err := def.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	encode := func(d catalog.Descriptor) []byte {
		v, err := catalog.EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	for _, c := range []struct {
		name string
		put  logentry.TablePut
		def  bool
	}{
		{"table", logentry.TablePut{Key: catalog.DescriptorKey(9), Value: encode(def)}, true},
		{"stream", logentry.TablePut{Key: catalog.DescriptorKey(10), Value: encode(catalog.NewStream(10))}, true},
		{"consumer", logentry.TablePut{Key: catalog.DescriptorKey(11), Value: encode(testConsumer(11, 10, false))}, true},
		{"nominal type", logentry.TablePut{Key: catalog.DescriptorKey(12), Value: encode(&catalog.NominalType{ID: 12, Base: types.Of(types.Int64)})}, true},
		{"queue", logentry.TablePut{Key: catalog.DescriptorKey(13), Value: encode(testQueue(13, false))}, true},
		{"schedule", logentry.TablePut{Key: catalog.DescriptorKey(14), Value: encode(testSchedule(14))}, true},
		{"namespace", logentry.TablePut{Key: catalog.DescriptorKey(catalog.PublicID), Value: encode(&catalog.Namespace{ID: catalog.PublicID})}, false},
		{"name", logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "t"), Value: []byte{1}}, false},
		{"auth role", logentry.TablePut{Key: catalog.RoleSpan().Start, Value: []byte{1}}, false},
		{"auth grant", logentry.TablePut{Key: catalog.GrantSpan().Start, Value: []byte{1}}, false},
		{"auth token", logentry.TablePut{Key: catalog.TokenKey(1), Value: []byte{1}}, false},
		{"auth issuer", logentry.TablePut{Key: catalog.IssuerSpan().Start, Value: []byte{1}}, false},
		{"auth token_hash", logentry.TablePut{Key: catalog.TokenHashSpan().Start, Value: []byte{1}}, false},
	} {
		if got, err := isDefinition(c.put); err != nil || got != c.def {
			t.Errorf("%s: isDefinition = (%v, %v), want %v", c.name, got, err, c.def)
		}
	}
	bad := logentry.TablePut{Key: catalog.DescriptorKey(9), Value: []byte{0xff}}
	if _, err := isDefinition(bad); err == nil || !strings.Contains(err.Error(), "object 9") {
		t.Errorf("isDefinition on corrupt descriptor = %v, want error naming object 9", err)
	}
	if _, err := putsSchedule(bad); err == nil || !strings.Contains(err.Error(), "object 9") {
		t.Errorf("putsSchedule on corrupt descriptor = %v, want error naming object 9", err)
	}
	for _, tc := range []struct {
		name  string
		value []byte
	}{
		{"corrupt inner table payload", []byte{0x12, 0x01, 0xff}},
		{"key version zero", []byte{0x12, 0x00}},
	} {
		put := logentry.TablePut{Key: catalog.DescriptorKey(9), Value: tc.value}
		if _, err := putsSchedule(put); err == nil || !strings.Contains(err.Error(), "object 9") {
			t.Errorf("putsSchedule(%s) = %v, want error naming object 9", tc.name, err)
		}
		// isDefinition peeks only the outer kind; RecordDelta validates the full descriptor first.
		if got, err := isDefinition(put); err != nil || !got {
			t.Errorf("isDefinition(%s) = (%v, %v), want (true, nil)", tc.name, got, err)
		}
	}
	if got, err := putsSchedule(logentry.TablePut{Key: catalog.DescriptorKey(14), Value: encode(testSchedule(14))}); err != nil || !got {
		t.Errorf("putsSchedule(schedule) = (%v, %v), want (true, nil)", got, err)
	}
	if got, err := putsSchedule(logentry.TablePut{Key: catalog.DescriptorKey(9), Value: encode(def)}); err != nil || got {
		t.Errorf("putsSchedule(table) = (%v, %v), want (false, nil)", got, err)
	}
}

func TestRecordDeltaRejectsCorruptAndInvalidTableDescriptors(t *testing.T) {
	s := New(Config{
		BaseVersion: 0,
		Meta: MetaShard{
			View:               nil,
			WaitApplied:        nil,
			WaitCatalogApplied: nil,
			CatalogVersion:     nil,
		},
		DataShards:      nil,
		WakeTransitions: func() {},
		WakeRetirement:  func() {},
		WakeOutboxRetry: func() {},
		ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
	})
	for _, tc := range []struct {
		name  string
		value []byte
	}{
		{"corrupt outer wire bytes", []byte{0xff}},
		{"corrupt inner table payload", []byte{0x12, 0x01, 0xff}},
		{"key version zero", []byte{0x12, 0x00}},
	} {
		if _, err := s.RecordDelta(1, []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(77), Value: tc.value},
		}); err == nil || !strings.Contains(err.Error(), "object 77") {
			t.Errorf("RecordDelta(%s) = %v, want error naming object 77", tc.name, err)
		}
	}
}

func TestTheUnpausedDeliveriesAreTheConsumersAndQueuesNotPaused(t *testing.T) {
	put := func(d catalog.Descriptor) logentry.Mutation {
		value, err := catalog.EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: catalog.DescriptorKey(d.Object().ID), Value: value}
	}
	got, schedules, err := unpausedDeliveries([]logentry.Mutation{
		put(testStream(1)), put(testConsumer(2, 1, false)), put(testConsumer(3, 1, true)),
		put(testQueue(4, false)), put(testQueue(5, true)), put(testSchedule(7)),
		logentry.TablePut{Key: catalog.IDCounterKey(), Value: []byte{1}},
		logentry.TableDelete{Key: catalog.DescriptorKey(6)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := []ids.ObjectID{2, 4, 7}; !slices.Equal(got, want) || !schedules {
		t.Fatalf("unpausedDeliveries = (%v, %v), want (%v, true)", got, schedules, want)
	}
	if _, schedules, err := unpausedDeliveries([]logentry.Mutation{put(testStream(1)), put(testQueue(4, false))}); err != nil || schedules {
		t.Fatalf("unpausedDeliveries without schedule = (%v, %v), want (false, nil)", schedules, err)
	}
	if _, _, err := unpausedDeliveries([]logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(8), Value: []byte{0xff}}}); err == nil || !strings.Contains(err.Error(), "object 8") {
		t.Errorf("unpausedDeliveries on corrupt descriptor = %v, want error naming object 8", err)
	}
}

func TestRecordDeltaResetAndLag(t *testing.T) {
	s := New(Config{
		BaseVersion: 0,
		Meta: MetaShard{
			View:               nil,
			WaitApplied:        nil,
			WaitCatalogApplied: nil,
			CatalogVersion:     nil,
		},
		DataShards: []Shard{{
			ID:                 "global",
			IsGlobal:           true,
			CatalogVersion:     func() logentry.LSN { return 0 },
			CommittedLSN:       nil,
			Leading:            nil,
			View:               nil,
			WaitCatalogApplied: nil,
			WaitAppliedLSN:     nil,
		}},
		WakeTransitions: func() {},
		WakeRetirement:  func() {},
		WakeOutboxRetry: func() {},
		ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
	})
	schedRaw, err := catalog.EncodeDescriptor(testSchedule(7))
	if err != nil {
		t.Fatal(err)
	}
	nameMut := logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "t"), Value: []byte{1}}
	schedMut := logentry.TablePut{Key: catalog.DescriptorKey(7), Value: schedRaw}
	isSched, err := s.RecordDelta(3, []logentry.Mutation{nameMut})
	if err != nil || isSched {
		t.Fatalf("RecordDelta(3) = (%v, %v), want (false, nil)", isSched, err)
	}
	isSched, err = s.RecordDelta(5, []logentry.Mutation{schedMut})
	if err != nil || !isSched || s.ScheduleVersion() != 5 {
		t.Fatalf("RecordDelta(5) = (%v, %v) schedVer=%d, want (true, nil) 5", isSched, err, s.ScheduleVersion())
	}
	if _, ok := s.deltasFor(0, 5); !ok {
		t.Fatal("deltasFor(0, 5) = false, want true")
	}
	if got := s.LagVersions(0, 5); got != 2 {
		t.Fatalf("LagVersions(0, 5) = %d, want 2", got)
	}
	// Reset raises baseVersion and schedules.
	s.Reset(4)
	if _, ok := s.deltasFor(0, 5); ok {
		t.Fatal("deltasFor(0, 5) = true after Reset(4)")
	}
	if s.ScheduleVersion() != 5 {
		t.Fatalf("ScheduleVersion after Reset(4) = %d, want 5", s.ScheduleVersion())
	}
}

func TestApplyDeltaAndSyncFromDiffRejectUnknownShard(t *testing.T) {
	s := New(Config{
		BaseVersion: 0,
		Meta: MetaShard{
			View:               nil,
			WaitApplied:        nil,
			WaitCatalogApplied: nil,
			CatalogVersion:     nil,
		},
		DataShards: []Shard{{
			ID:                 "shard_1",
			IsGlobal:           false,
			CatalogVersion:     func() logentry.LSN { return 0 },
			CommittedLSN:       nil,
			Leading:            nil,
			View:               nil,
			WaitCatalogApplied: nil,
			WaitAppliedLSN:     nil,
		}},
		WakeTransitions: func() {},
		WakeRetirement:  func() {},
		WakeOutboxRetry: func() {},
		ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
	})
	if err := s.ApplyDelta(t.Context(), "missing", 1, nil); err == nil {
		t.Fatal("ApplyDelta on unknown shard returned nil, want error")
	}
	if err := s.SyncFromDiff(t.Context(), "missing"); err == nil {
		t.Fatal("SyncFromDiff on unknown shard returned nil, want error")
	}
}

type stubBaseAdj struct {
	queryprocessor.Adjudicator
	commits int
	onAlone func() queryprocessor.Alone
}

func (s *stubBaseAdj) Commit(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
	s.commits++
	return commitrequest.Answer{Kind: commitrequest.Committed}, nil
}

func (s *stubBaseAdj) Alone(context.Context) (queryprocessor.Alone, error) {
	return s.onAlone(), nil
}

type stubAlone struct {
	queryprocessor.Alone
	ended int
}

func (a *stubAlone) Commit(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
	return commitrequest.Answer{Kind: commitrequest.Committed}, nil
}

func (a *stubAlone) End() { a.ended++ }

func TestMetaAdjudicatorDDLGateSerializesCatalogCommits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		syncer := New(Config{
			BaseVersion: 0,
			Meta: MetaShard{
				View:               nil,
				WaitApplied:        nil,
				WaitCatalogApplied: nil,
				CatalogVersion:     nil,
			},
			DataShards: []Shard{{
				ID:                 "global",
				IsGlobal:           true,
				CatalogVersion:     func() logentry.LSN { return 0 },
				CommittedLSN:       nil,
				Leading:            nil,
				View:               nil,
				WaitCatalogApplied: nil,
				WaitAppliedLSN:     nil,
			}},
			WakeTransitions: func() {},
			WakeRetirement:  func() {},
			WakeOutboxRetry: func() {},
			ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
		})
		al := &stubAlone{}
		base := &stubBaseAdj{onAlone: func() queryprocessor.Alone { return al }}
		meta := MetaShard{
			View:               nil,
			WaitApplied:        nil,
			WaitCatalogApplied: func(context.Context) error { return nil },
			CatalogVersion:     func() logentry.LSN { return 0 },
		}
		ma := NewMetaAdjudicator(base, syncer, meta)

		alone, err := ma.Alone(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		entered := make(chan struct{})
		w := testworkers.Start(1, func(int) error {
			defer close(entered)
			_, err := ma.Commit(t.Context(), commitrequest.Request{CatalogChange: opt.Some(commitrequest.CatalogChange{})})
			return err
		})
		synctest.Wait()
		select {
		case <-entered:
			alone.End()
			_ = w.Wait()
			t.Fatal("catalog Commit bypassed ddlGate while Alone was held")
		default:
		}
		// Calling End twice must release ddlGate only once.
		alone.End()
		alone.End()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if base.commits != 1 || al.ended != 2 {
			t.Fatalf("commits=%d ended=%d, want 1 and 2", base.commits, al.ended)
		}
		// Verify ddlGate still has capacity 1 (not double-released).
		if got := len(ma.ddlGate); got != 0 {
			t.Fatalf("ddlGate len=%d, want 0", got)
		}
	})
}

type fakeLeader struct {
	answers []commitrequest.Answer
	commits int
}

func (f *fakeLeader) Commit(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
	i := f.commits
	f.commits++
	if i < len(f.answers) {
		return f.answers[i], nil
	}
	return commitrequest.Answer{}, errors.New("unexpected extra commit")
}

func (f *fakeLeader) Release(logentry.Ticket) {}

func TestApplyDeltaRetriesOnAbortedAndStopsWhenCatalogReached(t *testing.T) {
	var catVer atomic.Uint64
	fl := &fakeLeader{answers: []commitrequest.Answer{
		{Kind: commitrequest.Aborted, LSN: 4},
		{Kind: commitrequest.BuildAgain, Catalog: 5},
	}}
	s := New(Config{
		BaseVersion: 0,
		Meta: MetaShard{
			View:               nil,
			WaitApplied:        nil,
			WaitCatalogApplied: nil,
			CatalogVersion:     nil,
		},
		DataShards: []Shard{{
			ID:                 "shard_1",
			IsGlobal:           false,
			CatalogVersion:     func() logentry.LSN { return logentry.LSN(catVer.Load()) },
			CommittedLSN:       func() logentry.LSN { return 2 },
			Leading:            func() (shardcommit.Leader, error) { return fl, nil },
			View:               func() (*statemachine.View, error) { return nil, errors.New("unexpected view") },
			WaitCatalogApplied: nil,
			WaitAppliedLSN: func(_ context.Context, target logentry.LSN) error {
				catVer.Store(uint64(target))
				return nil
			},
		}},
		WakeTransitions: func() {},
		WakeRetirement:  func() {},
		WakeOutboxRetry: func() {},
		ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
	})
	err := s.ApplyDelta(t.Context(), "shard_1", 5, []logentry.Mutation{
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "t"), Value: []byte{1}},
	})
	if err != nil {
		t.Fatalf("ApplyDelta err = %v, want nil", err)
	}
	if fl.commits != 2 {
		t.Fatalf("ApplyDelta commits = %d, want 2", fl.commits)
	}
}

func TestCatalogDiffIncludesAllAuthKeyKinds(t *testing.T) {
	roleKey := append(slices.Clone(catalog.RoleSpan().Start), "r"...)
	grantKey := append(slices.Clone(catalog.GrantSpan().Start), "g"...)
	tokenKey := catalog.TokenKey(1)
	issuerKey := append(slices.Clone(catalog.IssuerSpan().Start), "iss"...)
	hashKey := append(slices.Clone(catalog.TokenHashSpan().Start), make([]byte, 32)...)
	metaKeys := map[string][]byte{
		string(roleKey):   {1},
		string(grantKey):  {2},
		string(tokenKey):  {3},
		string(issuerKey): {4},
		string(hashKey):   {5},
	}
	scanMeta := func(lower, upper []byte, fn func(key, value []byte) error) error {
		var keys []string
		for k := range metaKeys {
			if string(lower) <= k && (len(upper) == 0 || k < string(upper)) {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		for _, k := range keys {
			if err := fn([]byte(k), metaKeys[k]); err != nil {
				return err
			}
		}
		return nil
	}
	scanEmpty := func(_, _ []byte, _ func(key, value []byte) error) error { return nil }
	changes, err := catalog.Diff(scanMeta, scanEmpty)
	if err != nil {
		t.Fatalf("catalog.Diff: %v", err)
	}
	if len(changes) != len(metaKeys) {
		t.Fatalf("catalog.Diff returned %d changes, want %d: %+v", len(changes), len(metaKeys), changes)
	}
	for _, c := range changes {
		put, ok := c.Change.(logentry.TablePut)
		if !ok {
			t.Fatalf("expected TablePut for auth key, got %T", c.Change)
		}
		if _, exists := metaKeys[string(put.Key)]; !exists {
			t.Fatalf("unexpected key %x in diff", put.Key)
		}
	}
}
