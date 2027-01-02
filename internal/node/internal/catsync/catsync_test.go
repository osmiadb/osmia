package catsync

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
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
		Anchor:         catalog.CommitTimeAt(ids.EpochMicros(1)),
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
	if _, _, err := descriptorFlags(bad); err == nil || !strings.Contains(err.Error(), "object 9") {
		t.Errorf("descriptorFlags on corrupt descriptor = %v, want error naming object 9", err)
	}
	for _, tc := range []struct {
		name  string
		value []byte
	}{
		{"corrupt inner table payload", []byte{0x12, 0x01, 0xff}},
		{"key version zero", []byte{0x12, 0x00}},
	} {
		put := logentry.TablePut{Key: catalog.DescriptorKey(9), Value: tc.value}
		if _, _, err := descriptorFlags(put); err == nil || !strings.Contains(err.Error(), "object 9") {
			t.Errorf("descriptorFlags(%s) = %v, want error naming object 9", tc.name, err)
		}
		// isDefinition peeks only the outer kind; RecordDelta validates the full descriptor first.
		if got, err := isDefinition(put); err != nil || !got {
			t.Errorf("isDefinition(%s) = (%v, %v), want (true, nil)", tc.name, got, err)
		}
	}
	if isSched, isEv, err := descriptorFlags(logentry.TablePut{Key: catalog.DescriptorKey(14), Value: encode(testSchedule(14))}); err != nil || !isSched || isEv {
		t.Errorf("descriptorFlags(schedule) = (%v, %v, %v), want (true, false, nil)", isSched, isEv, err)
	}
	if isSched, isEv, err := descriptorFlags(logentry.TablePut{Key: catalog.DescriptorKey(9), Value: encode(def)}); err != nil || isSched || isEv {
		t.Errorf("descriptorFlags(table) = (%v, %v, %v), want (false, false, nil)", isSched, isEv, err)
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
		OnDroppedTables: nil,
	})
	for _, tc := range []struct {
		name  string
		value []byte
	}{
		{"corrupt outer wire bytes", []byte{0xff}},
		{"corrupt inner table payload", []byte{0x12, 0x01, 0xff}},
		{"key version zero", []byte{0x12, 0x00}},
	} {
		if _, err := s.RecordDelta(1, opt.None[ids.Stamp](), []logentry.Mutation{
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
			Alone:              nil,
			View:               nil,
			WaitCatalogApplied: nil,
			WaitAppliedLSN:     nil,
			StoppedFor:         nil,
			AddPendingAudit:    nil,
			EmitDropKillEvents: nil,
			NoteDropKillsLeft:  nil,
		}},
		WakeTransitions: func() {},
		WakeRetirement:  func() {},
		WakeOutboxRetry: func() {},
		ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
		OnDroppedTables: nil,
	})
	schedRaw, err := catalog.EncodeDescriptor(testSchedule(7))
	if err != nil {
		t.Fatal(err)
	}
	nameMut := logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "t"), Value: []byte{1}}
	schedMut := logentry.TablePut{Key: catalog.DescriptorKey(7), Value: schedRaw}
	eff, err := s.RecordDelta(3, opt.None[ids.Stamp](), []logentry.Mutation{nameMut})
	if err != nil || eff.Schedules || eff.Drops {
		t.Fatalf("RecordDelta(3) = (%+v, %v), want zero effects", eff, err)
	}
	eff, err = s.RecordDelta(5, opt.None[ids.Stamp](), []logentry.Mutation{schedMut})
	if err != nil || !eff.Schedules || eff.Drops || s.ScheduleVersion() != 5 || s.DropVersion() != 0 {
		t.Fatalf("RecordDelta(5) = (%+v, %v) schedVer=%d dropVer=%d, want schedules=true 5 0", eff, err, s.ScheduleVersion(), s.DropVersion())
	}
	if _, ok := s.deltasFor(0, 5); !ok {
		t.Fatal("deltasFor(0, 5) = false, want true")
	}
	if got := s.LagVersions(0, 5); got != 2 {
		t.Fatalf("LagVersions(0, 5) = %d, want 2", got)
	}
	// Reset raises baseVersion, schedules, and drops.
	s.Reset(4)
	if _, ok := s.deltasFor(0, 5); ok {
		t.Fatal("deltasFor(0, 5) = true after Reset(4)")
	}
	if s.ScheduleVersion() != 5 {
		t.Fatalf("ScheduleVersion after Reset(4) = %d, want 5", s.ScheduleVersion())
	}
	if s.DropVersion() != 4 {
		t.Fatalf("DropVersion after Reset(4) = %d, want 4", s.DropVersion())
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
			Alone:              nil,
			View:               nil,
			WaitCatalogApplied: nil,
			WaitAppliedLSN:     nil,
			StoppedFor:         nil,
			AddPendingAudit:    nil,
			EmitDropKillEvents: nil,
			NoteDropKillsLeft:  nil,
		}},
		WakeTransitions: func() {},
		WakeRetirement:  func() {},
		WakeOutboxRetry: func() {},
		ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
		OnDroppedTables: nil,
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
				Alone:              nil,
				View:               nil,
				WaitCatalogApplied: nil,
				WaitAppliedLSN:     nil,
				StoppedFor:         nil,
				AddPendingAudit:    nil,
				EmitDropKillEvents: nil,
				NoteDropKillsLeft:  nil,
			}},
			WakeTransitions: func() {},
			WakeRetirement:  func() {},
			WakeOutboxRetry: func() {},
			ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
			OnDroppedTables: nil,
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
	reqs    []commitrequest.Request
	commits int
}

func (f *fakeLeader) Commit(_ context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	f.reqs = append(f.reqs, req)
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
			Alone:              nil,
			View:               func() (*statemachine.View, error) { return nil, errors.New("unexpected view") },
			WaitCatalogApplied: nil,
			WaitAppliedLSN: func(_ context.Context, target logentry.LSN) error {
				catVer.Store(uint64(target))
				return nil
			},
			StoppedFor:         nil,
			AddPendingAudit:    nil,
			EmitDropKillEvents: nil,
			NoteDropKillsLeft:  nil,
		}},
		WakeTransitions: func() {},
		WakeRetirement:  func() {},
		WakeOutboxRetry: func() {},
		ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
		OnDroppedTables: nil,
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

type failRemoveFS struct {
	vfs.FS
	fail atomic.Bool
	err  error
}

func (f *failRemoveFS) Remove(name string) error {
	if f.fail.Load() {
		return f.err
	}
	return f.FS.Remove(name)
}

func openCatsyncMachine(t *testing.T, fsys vfs.FS, dir string) *statemachine.Machine {
	t.Helper()
	clk := clock.NewVirtual(clock.Real{})
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	pool := kv.NewPool(kv.PoolOptions{})
	m, err := statemachine.Open(fsys, dir, statemachine.Options{
		Tables:      kv.Options{OnBroken: func(error) {}, Clock: clk, Pool: pool, Executor: ex},
		Streams:     stream.Options{OnBroken: func(error) {}, Files: pool.Files(), SegmentSize: 1024},
		Columnar:    columnar.Options{Cache: columnar.NewChunkCache(0), OnCorrupt: func(error) {}, OnFatalIO: func(error) {}, Files: pool.Files()},
		CatalogOnly: false,
	})
	if err != nil {
		_ = pool.Close()
		_ = ex.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = m.Close()
		_ = pool.Close()
		_ = ex.Close()
	})
	return m
}

func TestRecordDeltaTracksDropVersion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		meta := openCatsyncMachine(t, vfs.NewMem(), "meta")
		streamDesc, err := catalog.EncodeDescriptor(testStream(10))
		if err != nil {
			t.Fatal(err)
		}
		queueDesc, err := catalog.EncodeDescriptor(testQueue(11, false))
		if err != nil {
			t.Fatal(err)
		}
		consumerDesc, err := catalog.EncodeDescriptor(testConsumer(12, 10, false))
		if err != nil {
			t.Fatal(err)
		}
		raw, err := logentry.EncodeEntry(logentry.Entry{
			LSN: 1,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: catalog.DescriptorKey(10), Value: streamDesc},
				logentry.TablePut{Key: catalog.DescriptorKey(11), Value: queueDesc},
				logentry.TablePut{Key: catalog.DescriptorKey(12), Value: consumerDesc},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := meta.Apply(1, raw); err != nil {
			t.Fatal(err)
		}
		s := New(Config{
			BaseVersion: 0,
			Meta: MetaShard{
				View:               meta.Views().View,
				WaitApplied:        nil,
				WaitCatalogApplied: nil,
				CatalogVersion:     meta.CatalogVersion,
			},
			DataShards:      nil,
			WakeTransitions: func() {},
			WakeRetirement:  func() {},
			WakeOutboxRetry: func() {},
			ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
			OnDroppedTables: nil,
		})
		for i, id := range []catalog.ObjectID{10, 11, 12} {
			ver := logentry.LSN(2 + i)
			eff, err := s.RecordDelta(ver, opt.None[ids.Stamp](), []logentry.Mutation{logentry.TableDelete{Key: catalog.DescriptorKey(id)}})
			if err != nil {
				t.Fatalf("RecordDelta(drop %d): %v", id, err)
			}
			if !eff.Drops || eff.Schedules || s.DropVersion() != ver {
				t.Fatalf("RecordDelta(drop %d) = (%+v, dropVer=%d), want drops=true schedules=false %d", id, eff, s.DropVersion(), ver)
			}
		}
		// TableDeleteRange alongside a catalog key update (e.g. DROP TABLE or
		// ALTER TABLE dropping a span) must also advance DropVersion so Data
		// Shards receive the range deletion without waiting for a later request.
		rowSpan := catalog.TableSpans(10)[0]
		eff, err := s.RecordDelta(5, opt.None[ids.Stamp](), []logentry.Mutation{
			logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "t")},
			logentry.TableDeleteRange{Lower: rowSpan.Start, Upper: rowSpan.End},
		})
		if err != nil {
			t.Fatalf("RecordDelta(TableDeleteRange): %v", err)
		}
		if !eff.Drops || eff.Schedules || s.DropVersion() != 5 {
			t.Fatalf("RecordDelta(TableDeleteRange) = (%+v, dropVer=%d), want drops=true schedules=false 5", eff, s.DropVersion())
		}
	})
}

func TestApplyDiffRefreshPreservesDiffPendingAndPropagatesCloseErr(t *testing.T) {
	t.Run("refresh_on_aborted_preserves_cursor_and_sets_needs_pass", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m := openCatsyncMachine(t, vfs.NewMem(), "shard")
			dpKey := streamkey.StreamDiffPendingKey(10)
			raw, err := logentry.EncodeEntry(logentry.Entry{
				LSN: 1,
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{Cursor: 42})},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(1, raw); err != nil {
				t.Fatal(err)
			}
			fl := &fakeLeader{answers: []commitrequest.Answer{
				{Kind: commitrequest.Aborted, LSN: 1},
				{Kind: commitrequest.Committed, LSN: 2},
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
					CatalogVersion:     func() logentry.LSN { return 0 },
					CommittedLSN:       func() logentry.LSN { return 1 },
					Leading:            func() (shardcommit.Leader, error) { return fl, nil },
					Alone:              nil,
					View:               m.Views().View,
					WaitCatalogApplied: nil,
					WaitAppliedLSN:     func(context.Context, logentry.LSN) error { return nil },
					StoppedFor:         nil,
					AddPendingAudit:    nil,
					EmitDropKillEvents: nil,
					NoteDropKillsLeft:  nil,
				}},
				WakeTransitions: func() {},
				WakeRetirement:  func() {},
				WakeOutboxRetry: func() {},
				ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
				OnDroppedTables: nil,
			})
			post, err := s.applyDiff(t.Context(), s.byID["shard_1"], 0, 5, opt.None[ids.Stamp](), []logentry.Mutation{
				logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})},
			})
			if post != nil {
				post(t.Context())
			}
			if err != nil {
				t.Fatalf("applyDiff err = %v, want nil", err)
			}
			if len(fl.reqs) != 2 {
				t.Fatalf("commits = %d, want 2", len(fl.reqs))
			}
			if fl.reqs[1].Snapshot != 1 {
				t.Fatalf("retry Snapshot = %d, want 1", fl.reqs[1].Snapshot)
			}
			put, ok := fl.reqs[1].Mutations[0].(logentry.TablePut)
			if !ok {
				t.Fatalf("retry mutation type = %T, want TablePut", fl.reqs[1].Mutations[0])
			}
			dp, err := streamkey.DecodeDiffPending(put.Value)
			if err != nil || dp != (streamkey.DiffPending{Cursor: 42, NeedsPass: true}) {
				t.Fatalf("retry diff_pending = (%+v, %v), want {42, true}", dp, err)
			}
		})
	})

	t.Run("refresh_returns_view_close_error", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			removeErr := errors.New("injected remove failure")
			fsys := &failRemoveFS{FS: vfs.NewMem(), err: removeErr}
			m := openCatsyncMachine(t, fsys, "shard")
			// Emit and drop a stream so closing the pinned view triggers Reclaim removal.
			ev, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Payload: logentry.NewEventBytes([]byte("x"))})
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range []logentry.Entry{
				{LSN: 1, LeaderTime: ids.Stamp(1), Mutations: []logentry.Mutation{logentry.StreamAppend{Stream: 1, Position: 0, Events: [][]byte{ev}}}},
				{LSN: 2, LeaderTime: ids.Stamp(2), Mutations: []logentry.Mutation{logentry.StreamDelete{Stream: 1, Drop: true}}},
			} {
				raw, err := logentry.EncodeEntry(e)
				if err != nil {
					t.Fatal(err)
				}
				if err := m.Apply(e.LSN, raw); err != nil {
					t.Fatal(err)
				}
			}
			pinned, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			fsys.fail.Store(true)
			fl := &fakeLeader{answers: []commitrequest.Answer{
				{Kind: commitrequest.Aborted, LSN: 2},
			}}
			dpKey := streamkey.StreamDiffPendingKey(10)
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
					CommittedLSN:       func() logentry.LSN { return 2 },
					Leading:            func() (shardcommit.Leader, error) { return fl, nil },
					Alone:              nil,
					View:               func() (*statemachine.View, error) { return pinned, nil },
					WaitCatalogApplied: nil,
					WaitAppliedLSN:     func(context.Context, logentry.LSN) error { return nil },
					StoppedFor:         nil,
					AddPendingAudit:    nil,
					EmitDropKillEvents: nil,
					NoteDropKillsLeft:  nil,
				}},
				WakeTransitions: func() {},
				WakeRetirement:  func() {},
				WakeOutboxRetry: func() {},
				ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
				OnDroppedTables: nil,
			})
			post, err := s.applyDiff(t.Context(), s.byID["shard_1"], 0, 5, opt.None[ids.Stamp](), []logentry.Mutation{
				logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})},
			})
			if post != nil {
				post(t.Context())
			}
			if !errors.Is(err, removeErr) {
				t.Fatalf("applyDiff err = %v, want wrapped %v from View.Close", err, removeErr)
			}
		})
	})
}

func TestSyncPropagatesMetaLeaderTimeInMinCommitTime(t *testing.T) {
	metaTime := time.Date(2026, 12, 23, 22, 0, 0, 123, time.UTC)

	t.Run("delta_sync", func(t *testing.T) {
		var catVer atomic.Uint64
		fl := &fakeLeader{answers: []commitrequest.Answer{
			{Kind: commitrequest.Committed, LSN: 1},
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
				CommittedLSN:       func() logentry.LSN { return 0 },
				Leading:            func() (shardcommit.Leader, error) { return fl, nil },
				Alone:              nil,
				View:               nil,
				WaitCatalogApplied: func(context.Context) error { return nil },
				WaitAppliedLSN: func(context.Context, logentry.LSN) error {
					catVer.Store(5)
					return nil
				},
				StoppedFor:         nil,
				AddPendingAudit:    nil,
				EmitDropKillEvents: nil,
				NoteDropKillsLeft:  nil,
			}},
			WakeTransitions: func() {},
			WakeRetirement:  func() {},
			WakeOutboxRetry: func() {},
			ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
			OnDroppedTables: nil,
		})
		if _, err := s.RecordDelta(5, opt.Some(ids.StampOf(metaTime)), []logentry.Mutation{
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "t"), Value: []byte{1}},
		}); err != nil {
			t.Fatalf("RecordDelta: %v", err)
		}
		if err := s.SyncShardsTo(t.Context(), 5, "shard_1"); err != nil {
			t.Fatalf("SyncShardsTo: %v", err)
		}
		if len(fl.reqs) != 1 || fl.reqs[0].MinCommitTime != opt.Some(ids.StampOf(metaTime)) {
			t.Fatalf("delta commit requests = %+v, want single request with MinCommitTime %v", fl.reqs, ids.StampOf(metaTime))
		}
	})

	t.Run("sync_from_diff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			meta := openCatsyncMachine(t, vfs.NewMem(), "meta")
			sh := openCatsyncMachine(t, vfs.NewMem(), "shard_1")
			raw, err := logentry.EncodeEntry(logentry.Entry{
				LSN:        1,
				LeaderTime: ids.StampOf(metaTime),
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "t"), Value: []byte{1}},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := meta.Apply(1, raw); err != nil {
				t.Fatal(err)
			}
			fl := &fakeLeader{answers: []commitrequest.Answer{
				{Kind: commitrequest.Committed, LSN: 1},
			}}
			s := New(Config{
				BaseVersion: 0,
				Meta: MetaShard{
					View:               meta.Views().View,
					WaitApplied:        func(context.Context) error { return nil },
					WaitCatalogApplied: nil,
					CatalogVersion:     meta.CatalogVersion,
				},
				DataShards: []Shard{{
					ID:                 "shard_1",
					IsGlobal:           false,
					CatalogVersion:     sh.CatalogVersion,
					CommittedLSN:       func() logentry.LSN { return 0 },
					Leading:            func() (shardcommit.Leader, error) { return fl, nil },
					Alone:              nil,
					View:               sh.Views().View,
					WaitCatalogApplied: func(context.Context) error { return nil },
					WaitAppliedLSN:     func(context.Context, logentry.LSN) error { return nil },
					StoppedFor:         nil,
					AddPendingAudit:    nil,
					EmitDropKillEvents: nil,
					NoteDropKillsLeft:  nil,
				}},
				WakeTransitions: func() {},
				WakeRetirement:  func() {},
				WakeOutboxRetry: func() {},
				ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
				OnDroppedTables: nil,
			})
			if err := s.SyncFromDiff(t.Context(), "shard_1"); err != nil {
				t.Fatalf("SyncFromDiff: %v", err)
			}
			if len(fl.reqs) != 1 || fl.reqs[0].MinCommitTime != opt.Some(ids.StampOf(metaTime)) {
				t.Fatalf("syncFromDiff commit requests = %+v, want single request with MinCommitTime %v", fl.reqs, ids.StampOf(metaTime))
			}
		})
	})
}

func TestRecordDeltaAndWakeUnpausedForBackgroundControl(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, err := statemachine.Open(vfs.NewMem(), "global", statemachine.Options{
			Tables:   kv.Options{Clock: clock.Real{}},
			Streams:  stream.Options{},
			Columnar: columnar.Options{},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = m.Close() })

		putDesc := func(d catalog.Descriptor) logentry.TablePut {
			raw, err := catalog.EncodeDescriptor(d)
			if err != nil {
				t.Fatal(err)
			}
			return logentry.TablePut{Key: catalog.DescriptorKey(d.Object().ID), Value: raw}
		}
		putName := func(ns catalog.ObjectID, name string, target catalog.NameTarget) logentry.TablePut {
			raw, err := catalog.EncodeNameTarget(target)
			if err != nil {
				t.Fatal(err)
			}
			return logentry.TablePut{Key: catalog.NameKey(ns, name), Value: raw}
		}
		encodeEntry := func(lsn logentry.LSN, muts ...logentry.Mutation) []byte {
			data, err := logentry.EncodeEntry(logentry.Entry{CatalogVersion: lsn, Mutations: muts})
			if err != nil {
				t.Fatal(err)
			}
			return data
		}
		controlPut := func(st catalog.ControlState) logentry.TablePut {
			raw, err := catalog.EncodeControlState(st)
			if err != nil {
				t.Fatal(err)
			}
			return logentry.TablePut{Key: keys.ControlState.Tag(), Value: raw}
		}

		// Populate stream 1, active consumer 2, paused consumer 3, active queue 4, paused queue 5, active schedule 7, paused schedule 8.
		s1 := testStream(1)
		c2, c3 := testConsumer(2, 1, false), testConsumer(3, 1, true)
		q4, q5 := testQueue(4, false), testQueue(5, true)
		sc7 := testSchedule(7)
		sc7.PausedAt = opt.None[ids.EpochMicros]()
		sc8 := testSchedule(8)
		initData := encodeEntry(1,
			putName(catalog.NoNamespace, catalog.PublicName, catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}),
			putDesc(s1), putName(catalog.PublicID, "s1", s1.Object()),
			putDesc(c2), putName(catalog.PublicID, "c2", c2.Object()),
			putDesc(c3), putName(catalog.PublicID, "c3", c3.Object()),
			putDesc(q4), putName(catalog.PublicID, "q4", q4.Object()),
			putDesc(q5), putName(catalog.PublicID, "q5", q5.Object()),
			putDesc(sc7), putName(catalog.PublicID, "sc7", sc7.Object()),
			putDesc(sc8), putName(catalog.PublicID, "sc8", sc8.Object()),
		)
		if err := m.Apply(1, initData); err != nil {
			t.Fatal(err)
		}

		var wokeTrans, wokeOutbox int
		var ready []ids.ObjectID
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
				CatalogVersion:     m.CatalogVersion,
				CommittedLSN:       nil,
				Leading:            nil,
				Alone:              nil,
				View:               m.Views().View,
				WaitCatalogApplied: nil,
				WaitAppliedLSN:     nil,
				StoppedFor:         nil,
				AddPendingAudit:    nil,
				EmitDropKillEvents: nil,
				NoteDropKillsLeft:  nil,
			}},
			WakeTransitions: func() { wokeTrans++ },
			WakeRetirement:  func() {},
			WakeOutboxRetry: func() { wokeOutbox++ },
			ConsumersReady: func(_ ids.ShardID, ids []ids.ObjectID) {
				ready = append(ready, ids...)
			},
			OnDroppedTables: nil,
		})

		pauseMut := controlPut(catalog.ControlState{
			BackgroundPaused:         true,
			BackgroundPausedAtMicros: opt.Some(ids.EpochMicros(100)),
		})
		eff, err := s.RecordDelta(2, opt.None[ids.Stamp](), []logentry.Mutation{pauseMut})
		if err != nil || !eff.Schedules || !eff.ControlState || s.ScheduleVersion() != 2 || s.ControlStateVersion() != 2 {
			t.Fatalf("RecordDelta(pause) = (%+v, %v), schedVer=%d ctrlVer=%d, want Schedules=true ControlState=true ver=2", eff, err, s.ScheduleVersion(), s.ControlStateVersion())
		}
		if err := s.WakeUnpaused("global", 2, encodeEntry(2, pauseMut)); err != nil {
			t.Fatal(err)
		}
		if wokeTrans != 0 || len(ready) != 0 || wokeOutbox != 1 {
			t.Fatalf("after PAUSE BACKGROUND: wokeTrans=%d ready=%v wokeOutbox=%d, want 0 [] 1", wokeTrans, ready, wokeOutbox)
		}

		delCtrl := logentry.TableDelete{Key: append([]byte(nil), keys.ControlState.Tag()...)}
		delEff, err := s.RecordDelta(3, opt.None[ids.Stamp](), []logentry.Mutation{delCtrl})
		if err != nil || !delEff.Schedules || !delEff.ControlState || s.ControlStateVersion() != 3 {
			t.Fatalf("RecordDelta(delete control_state) = (%+v, %v), ctrlVer=%d, want Schedules=true ControlState=true ver=3", delEff, err, s.ControlStateVersion())
		}
		s.Reset(7)
		if s.ControlStateVersion() != 7 {
			t.Fatalf("ControlStateVersion after Reset(7) = %d, want 7", s.ControlStateVersion())
		}
		seeded := New(Config{
			BaseVersion:     9,
			Meta:            MetaShard{View: nil, WaitApplied: nil, WaitCatalogApplied: nil, CatalogVersion: nil},
			DataShards:      nil,
			WakeTransitions: func() {},
			WakeRetirement:  func() {},
			WakeOutboxRetry: func() {},
			ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
			OnDroppedTables: nil,
		})
		if seeded.ControlStateVersion() != 9 {
			t.Fatalf("seeded ControlStateVersion = %d, want 9", seeded.ControlStateVersion())
		}

		wokeTrans, wokeOutbox, ready = 0, 0, nil
		resumeMut := controlPut(catalog.ControlState{
			BackgroundPaused:     false,
			ScheduleResumeMicros: opt.Some(ids.EpochMicros(200)),
		})
		if err := s.WakeUnpaused("global", 3, encodeEntry(3, resumeMut)); err != nil {
			t.Fatal(err)
		}
		if wokeTrans != 1 || wokeOutbox != 1 || !slices.Equal(ready, []ids.ObjectID{2, 4, 7}) {
			t.Fatalf("after RESUME BACKGROUND: wokeTrans=%d wokeOutbox=%d ready=%v, want 1 1 [2 4 7]", wokeTrans, wokeOutbox, ready)
		}
	})
}

func TestRecordDeltaTracksEventVersionAndBaseVersionSeed(t *testing.T) {
	seeded := New(Config{
		BaseVersion:     11,
		Meta:            MetaShard{View: nil, WaitApplied: nil, WaitCatalogApplied: nil, CatalogVersion: nil},
		DataShards:      nil,
		WakeTransitions: func() {},
		WakeRetirement:  func() {},
		WakeOutboxRetry: func() {},
		ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
		OnDroppedTables: nil,
	})
	if got := seeded.EventVersion(); got != 11 {
		t.Fatalf("seeded EventVersion = %d, want 11", got)
	}
	evRaw, err := catalog.EncodeDescriptor(catalog.NewEvent(44))
	if err != nil {
		t.Fatal(err)
	}
	eff, err := seeded.RecordDelta(15, opt.None[ids.Stamp](), []logentry.Mutation{
		logentry.TablePut{Key: catalog.DescriptorKey(44), Value: evRaw},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !eff.Events || eff.Schedules || eff.Drops || seeded.EventVersion() != 15 {
		t.Fatalf("RecordDelta(event) = (%+v, eventVer=%d), want Events=true ver=15", eff, seeded.EventVersion())
	}
	seeded.Reset(19)
	if got := seeded.EventVersion(); got != 19 {
		t.Fatalf("EventVersion after Reset(19) = %d, want 19", got)
	}
	ctrlRaw, err := catalog.EncodeControlState(catalog.ControlState{BackgroundPaused: true, BackgroundPausedAtMicros: opt.Some(ids.EpochMicros(10))})
	if err != nil {
		t.Fatal(err)
	}
	eff, err = seeded.RecordDelta(21, opt.None[ids.Stamp](), []logentry.Mutation{
		logentry.TablePut{Key: append([]byte(nil), keys.ControlState.Tag()...), Value: ctrlRaw},
	})
	if err != nil || !eff.Events || !eff.ControlState || seeded.EventVersion() != 21 {
		t.Fatalf("RecordDelta(control_state) = (%+v, %v, eventVer=%d), want Events=true ControlState=true ver=21", eff, err, seeded.EventVersion())
	}
	if !mayTriggerRetirement([]logentry.Mutation{
		logentry.TablePut{Key: eventkey.EventDiffPendingKey(44), Value: eventkey.EncodeEventDiffPending(eventkey.EventDiffPending{NeedsPass: true})},
	}) {
		t.Fatal("mayTriggerRetirement returned false for EventDiffPendingKey")
	}
}
