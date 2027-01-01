package statemachine_test

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The keys of the tests of the catalog version. A row of the table 1 is
// data. The name of the table and the definition of the table are parts of
// the catalog.
var (
	rows          = tablekey.TableRowGroupSpan(1)
	rowKey        = string(rows.Start) + "r"
	nameKey       = string(keyspace.NameKey(1, "t"))
	descriptorKey = string(keyspace.DescriptorKey(1))
)

// catalogHistory writes and deletes keys of the catalog and data. want holds
// the catalog version after each entry: the LSN of the last entry that wrote
// or deleted a key of a kind of the catalog.
var catalogHistory = []struct {
	entry
	want logentry.LSN
}{
	{entry{t0, []logentry.Mutation{put(rowKey, "1")}}, 0},
	{entry{t0.Add(time.Microsecond), []logentry.Mutation{put(descriptorKey, "2"), put(rowKey, "2")}}, 2},
	{entry{t0.Add(2 * time.Microsecond), []logentry.Mutation{put(rowKey, "3"), emit(1, 0, "e")}}, 2},
	{entry{t0.Add(3 * time.Microsecond), []logentry.Mutation{del(nameKey)}}, 4},
	{entry{t0.Add(4 * time.Microsecond), []logentry.Mutation{delRange(string(rows.Start), string(rows.End))}}, 4},
	{entry{t0.Add(5 * time.Microsecond), []logentry.Mutation{put(nameKey, "6"), put(descriptorKey, "6")}}, 6},
	{entry{t0.Add(6 * time.Microsecond), []logentry.Mutation{put(rowKey, "7")}}, 6},
	{entry{t0.Add(7 * time.Microsecond), []logentry.Mutation{delRange(descriptorKey, string(keyspace.DescriptorKey(2)))}}, 8},
	{entry{t0.Add(8 * time.Microsecond), []logentry.Mutation{put(rowKey, "9")}}, 8},
}

// catalogIn returns the keys of the kinds of the catalog in v, and their
// values.
func catalogIn(t *testing.T, v *statemachine.View) map[string]string {
	t.Helper()
	got := map[string]string{}
	if err := v.Scan(nil, nil, func(key, value []byte) error {
		if logentry.ChangesCatalog(logentry.TableDelete{Key: key}) {
			got[string(key)] = string(value)
		}
		return nil
	}); err != nil {
		t.Fatalf("Scan of the View at LSN %d: %v", v.LSN(), err)
	}
	return got
}

// TestAViewGivesTheCatalogVersionOfItsState takes a View after each entry,
// and keeps it while the Machine applies the later entries, makes a
// checkpoint, and closes. Each View gives its LSN, the catalog version after
// the entry at that LSN, and the keys of the catalog at that version: the
// keys that the View at the version reads. Two Views with one catalog
// version read the same catalog. A Machine that opens on the directory
// starts with the catalog version of the last entry.
func TestAViewGivesTheCatalogVersionOfItsState(t *testing.T) {
	fsys := vfs.NewMem()
	m, _ := openMachine(t, fsys, smallSegments)
	if v := m.CatalogVersion(); v != 0 {
		t.Fatalf("the catalog version of the empty state is %d, want 0", v)
	}
	views := []*statemachine.View{view(t, m)}
	for i, c := range catalogHistory {
		applyAll(t, m, c.entry)
		if got := m.CatalogVersion(); got != c.want {
			t.Errorf("after the entry at LSN %d, CatalogVersion = %d, want %d", i+1, got, c.want)
		}
		views = append(views, view(t, m))
	}
	if err := m.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	// catalogs holds the catalog that the View at each catalog version
	// reads.
	catalogs := map[logentry.LSN]map[string]string{}
	for lsn, v := range views {
		want := logentry.LSN(0)
		if lsn > 0 {
			want = catalogHistory[lsn-1].want
		}
		if v.LSN() != logentry.LSN(lsn) || v.CatalogVersion() != want {
			t.Errorf("the View after the entry at LSN %d gives the LSN %d and the catalog version %d, want %d and %d", lsn, v.LSN(), v.CatalogVersion(), lsn, want)
		}
		got := catalogIn(t, v)
		if first, ok := catalogs[want]; ok && !maps.Equal(got, first) {
			t.Errorf("the View at LSN %d reads the catalog %q at the catalog version %d, and an earlier View at that version reads %q", lsn, got, want, first)
		}
		catalogs[want] = got
	}
	if catalogs[2][descriptorKey] != "2" || len(catalogs[8]) != 1 {
		t.Errorf("the catalogs %v are not those that the entries wrote", catalogs)
	}
	for _, v := range views {
		closeView(t, v)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	again, _ := openMachine(t, fsys, smallSegments)
	v := view(t, again)
	defer closeView(t, v)
	if again.CatalogVersion() != 8 || v.CatalogVersion() != 8 || v.LSN() != 9 {
		t.Errorf("after Open, the Machine has the catalog version %d, and a View gives the LSN %d and the catalog version %d; want 8, 9, and 8", again.CatalogVersion(), v.LSN(), v.CatalogVersion())
	}
}

// TestAViewGivesTheDataAndTheCatalogVersionOfOneEntry applies entries on one
// goroutine while other goroutines take Views. Each entry writes its LSN to
// a key of data, and every third entry also writes its LSN to a key of the
// catalog. So each View reads the data and the catalog of one entry: the key
// of data holds the LSN of the View, and the key of the catalog holds the
// catalog version of the View, the last multiple of 3 up to the LSN.
func TestAViewGivesTheDataAndTheCatalogVersionOfOneEntry(t *testing.T) {
	const entries, readers, viewsPerReader = 90, 4, 200
	dataKey, catKey := []byte(rowKey), []byte(descriptorKey)
	var data [][]byte
	for n := 1; n <= entries; n++ {
		mutations := []logentry.Mutation{put(string(dataKey), strconv.Itoa(n))}
		if n%3 == 0 {
			mutations = append(mutations, put(string(catKey), strconv.Itoa(n)))
		}
		data = append(data, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0.Add(time.Duration(n) * time.Microsecond)), Mutations: mutations}))
	}
	m := newMachine(t)
	check := func(v *statemachine.View) error {
		value, found, err := v.Get(dataKey)
		if err != nil {
			return err
		}
		if v.LSN() > 0 && (!found || string(value) != strconv.Itoa(int(v.LSN()))) {
			return fmt.Errorf("the View at LSN %d reads the data %q", v.LSN(), value)
		}
		value, found, err = v.Get(catKey)
		if err != nil {
			return err
		}
		want := v.LSN() / 3 * 3
		if v.CatalogVersion() != want || want > 0 && (!found || string(value) != strconv.Itoa(int(want))) {
			return fmt.Errorf("the View at LSN %d gives the catalog version %d and reads the catalog %q, want %d", v.LSN(), v.CatalogVersion(), value, want)
		}
		return nil
	}
	err := testworkers.Start(1+readers, func(i int) error {
		if i == 0 {
			for n, d := range data {
				if err := m.Apply(logentry.LSN(n+1), d); err != nil {
					return err
				}
			}
			return nil
		}
		for range viewsPerReader {
			v, err := m.Views().View()
			if err != nil {
				return err
			}
			err = check(v)
			last := v.LSN() == entries
			if cerr := v.Close(); cerr != nil {
				err = errors.Join(err, cerr)
			}
			if err != nil || last {
				return err
			}
		}
		return nil
	}).Wait()
	if err != nil {
		t.Fatal(err)
	}
}

// TestARecordOfAnOlderBuildStartsAtTheCatalogVersion0 opens a Machine on a
// state whose applied record has no catalog version, as an older build wrote
// it. The Machine starts with the catalog version 0, which names the catalog
// of that state, and moves to the LSN of the next entry that changes the
// catalog.
func TestARecordOfAnOlderBuildStartsAtTheCatalogVersion0(t *testing.T) {
	fsys := vfs.NewMem()
	var b kv.Batch
	b.Set([]byte(descriptorKey), []byte("old"))
	b.SetApplied(marshal(t, &internalv1.AppliedRecord{Lsn: 5, LeaderTime: timestamppb.New(t0)}))
	writeRoot(t, fsys, &b)
	m, _ := openMachine(t, fsys, smallSegments)
	v := view(t, m)
	defer closeView(t, v)
	if m.AppliedLSN() != 5 || m.CatalogVersion() != 0 || v.CatalogVersion() != 0 {
		t.Fatalf("after Open, the Machine is at LSN %d with the catalog version %d, and a View gives the catalog version %d; want 5, 0, and 0", m.AppliedLSN(), m.CatalogVersion(), v.CatalogVersion())
	}
	if got := catalogIn(t, v); got[descriptorKey] != "old" {
		t.Errorf("the View at the catalog version 0 reads the catalog %q", got)
	}
	applyAll(t, m, entry{t0.Add(time.Second), []logentry.Mutation{put(rowKey, "6")}})
	if m.CatalogVersion() != 0 {
		t.Errorf("after an entry of data, the catalog version is %d, want 0", m.CatalogVersion())
	}
	applyAll(t, m, entry{t0.Add(time.Second + time.Microsecond), []logentry.Mutation{put(descriptorKey, "new")}})
	if m.CatalogVersion() != 7 {
		t.Errorf("after an entry that writes the catalog at LSN 7, the catalog version is %d, want 7", m.CatalogVersion())
	}
}

// TestDataShardEntryCatalogVersionPropagationAndRecovery checks that a Data
// Shard entry carrying CatalogVersion > 0 sets AppliedRecord.catalog_version
// and Machine.CatalogVersion() to entry.CatalogVersion (including when
// entry.CatalogVersion > local LSN or when the entry carries synced catalog
// mutations), preserves it across subsequent entries with CatalogVersion == 0,
// and restores it across checkpoint recovery and log replay.
func TestDataShardEntryCatalogVersionPropagationAndRecovery(t *testing.T) {
	fsys := vfs.NewMem()
	m, _ := openMachine(t, fsys, smallSegments)

	entries := []struct {
		e    logentry.Entry
		want logentry.LSN
	}{
		// Synced catalog from Meta LSN 50 arrives at Data Shard LSN 1 (> local LSN)
		// with catalog mutations: entry.CatalogVersion wins over local LSN 1.
		{
			e: logentry.Entry{
				LeaderTime:     ids.StampOf(t0),
				CatalogVersion: 50,
				ShardMapEpoch:  1,
				Mutations:      []logentry.Mutation{put(descriptorKey, "v50")},
			},
			want: 50,
		},
		// Normal Data Shard write with CatalogVersion == 0 preserves 50.
		{
			e: logentry.Entry{
				LeaderTime:    ids.StampOf(t0.Add(time.Second)),
				ShardMapEpoch: 1,
				Mutations:     []logentry.Mutation{put(rowKey, "r1")},
			},
			want: 50,
		},
		// Explicit CatalogVersion > 0 on a data entry updates CatalogVersion to 75.
		{
			e: logentry.Entry{
				LeaderTime:     ids.StampOf(t0.Add(2 * time.Second)),
				CatalogVersion: 75,
				ShardMapEpoch:  2,
				Mutations:      []logentry.Mutation{put(rowKey, "r2")},
			},
			want: 75,
		},
	}

	var encoded [][]byte
	for i, tc := range entries {
		lsn := logentry.LSN(i + 1)
		data := mustEncode(t, tc.e)
		encoded = append(encoded, data)
		if err := m.Apply(lsn, data); err != nil {
			t.Fatalf("Apply(%d): %v", lsn, err)
		}
		if got := m.CatalogVersion(); got != tc.want {
			t.Errorf("after Apply(%d), Machine.CatalogVersion() = %d, want %d", lsn, got, tc.want)
		}
		v := view(t, m)
		if v.LSN() != lsn || v.CatalogVersion() != tc.want {
			t.Errorf("after Apply(%d), View = (LSN %d, CatalogVersion %d), want (%d, %d)", lsn, v.LSN(), v.CatalogVersion(), lsn, tc.want)
		}
		closeView(t, v)
	}

	// Checkpoint at LSN 3 (CatalogVersion 75) and reopen.
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, _ := openMachine(t, fsys, smallSegments)
	v := view(t, reopened)
	if reopened.AppliedLSN() != 3 || reopened.CatalogVersion() != 75 || v.LSN() != 3 || v.CatalogVersion() != 75 {
		t.Errorf("after reopen: Machine=(%d, %d) View=(%d, %d), want (3, 75)", reopened.AppliedLSN(), reopened.CatalogVersion(), v.LSN(), v.CatalogVersion())
	}
	closeView(t, v)

	// Replay an entry after checkpoint recovery with a new CatalogVersion.
	lsn4 := mustEncode(t, logentry.Entry{
		LeaderTime:     ids.StampOf(t0.Add(3 * time.Second)),
		CatalogVersion: 120,
		ShardMapEpoch:  2,
		Mutations:      []logentry.Mutation{put(descriptorKey, "v120")},
	})
	if err := reopened.Apply(4, lsn4); err != nil {
		t.Fatalf("Apply(4): %v", err)
	}
	if reopened.CatalogVersion() != 120 {
		t.Errorf("after replay Apply(4), CatalogVersion() = %d, want 120", reopened.CatalogVersion())
	}
	v = view(t, reopened)
	if v.LSN() != 4 || v.CatalogVersion() != 120 {
		t.Errorf("after replay Apply(4), View = (%d, %d), want (4, 120)", v.LSN(), v.CatalogVersion())
	}
	closeView(t, v)

	// Fresh replay of all 4 entries into a new Machine yields identical state
	// and CatalogVersion.
	replayed, _ := openMachine(t, vfs.NewMem(), smallSegments)
	for i, data := range append(encoded, lsn4) {
		if err := replayed.Apply(logentry.LSN(i+1), data); err != nil {
			t.Fatalf("replay Apply(%d): %v", i+1, err)
		}
	}
	if replayed.CatalogVersion() != reopened.CatalogVersion() {
		t.Errorf("replayed CatalogVersion = %d, want %d", replayed.CatalogVersion(), reopened.CatalogVersion())
	}
	if d1, d2 := digest(t, replayed), digest(t, reopened); d1 != d2 {
		t.Errorf("replayed digest %s != checkpoint+replay digest %s", d1, d2)
	}
}

func TestViewsCatalogVersionIsPublishedBeforeWaitCloses(t *testing.T) {
	fsys := vfs.NewMem()
	m, _ := openMachine(t, fsys, smallSegments)
	if got := m.Views().CatalogVersion(); got != 0 {
		t.Fatalf("initial Views().CatalogVersion() = %d, want 0", got)
	}

	steps := []struct {
		e    logentry.Entry
		want logentry.LSN
	}{
		{logentry.Entry{LeaderTime: ids.StampOf(t0), Mutations: []logentry.Mutation{put(rowKey, "1")}}, 0},
		{logentry.Entry{LeaderTime: ids.StampOf(t0.Add(time.Second)), Mutations: []logentry.Mutation{put(descriptorKey, "2")}}, 2},
		{logentry.Entry{LeaderTime: ids.StampOf(t0.Add(2 * time.Second)), Mutations: []logentry.Mutation{put(rowKey, "3")}}, 2},
		{logentry.Entry{LeaderTime: ids.StampOf(t0.Add(3 * time.Second)), CatalogVersion: 9, Mutations: []logentry.Mutation{put(nameKey, "9")}}, 9},
		{logentry.Entry{LeaderTime: ids.StampOf(t0.Add(4 * time.Second)), Mutations: []logentry.Mutation{put(rowKey, "5")}}, 9},
	}
	encoded := make([][]byte, len(steps))
	for i, s := range steps {
		encoded[i] = mustEncode(t, s.e)
	}

	ready := make(chan struct{})
	if err := testworkers.EachOn(2, 2, func(id int) error {
		for i, s := range steps {
			lsn := logentry.LSN(i + 1)
			if id == 0 {
				w := m.Views().Wait(lsn)
				ready <- struct{}{}
				<-w
				if got := m.Views().CatalogVersion(); got != s.want {
					return fmt.Errorf("at LSN %d immediately after Wait closes, Views().CatalogVersion() = %d, want %d", lsn, got, s.want)
				}
			} else {
				<-ready
				if err := m.Apply(lsn, encoded[i]); err != nil {
					return fmt.Errorf("Apply(%d): %w", lsn, err)
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, _ := openMachine(t, fsys, smallSegments)
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("close reopened: %v", err)
		}
	}()
	if got, want := reopened.Views().CatalogVersion(), reopened.CatalogVersion(); got != want || got != 9 {
		t.Fatalf("reopened Views().CatalogVersion() = %d, Machine.CatalogVersion() = %d, want 9", got, want)
	}
}

// TestCatalogVersionOnlyEntryChangesDigest checks that a Data-Shard-style
// entry carrying CatalogVersion > 0 with empty KV mutations changes both
// Machine.Digest() and View.Digest().
func TestCatalogVersionOnlyEntryChangesDigest(t *testing.T) {
	m1, _ := openMachine(t, vfs.NewMem(), smallSegments)
	m2, _ := openMachine(t, vfs.NewMem(), smallSegments)

	e1 := mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0)})
	e2 := mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0), CatalogVersion: 42})
	if err := m1.Apply(1, e1); err != nil {
		t.Fatalf("m1.Apply: %v", err)
	}
	if err := m2.Apply(1, e2); err != nil {
		t.Fatalf("m2.Apply: %v", err)
	}
	d1, d2 := digest(t, m1), digest(t, m2)
	if d1 == d2 {
		t.Fatalf("catalog-version-only entry did not change Machine.Digest(): %s", d1)
	}
	v2 := view(t, m2)
	defer closeView(t, v2)
	vd2, err := v2.Digest()
	if err != nil {
		t.Fatalf("v2.Digest: %v", err)
	}
	if vd2 != d2 {
		t.Errorf("v2.Digest = %s, want %s", vd2, d2)
	}
	if v2.LeaderTime() != opt.Some(ids.StampOf(t0)) {
		t.Errorf("v2.LeaderTime = %v, want %v", v2.LeaderTime(), t0)
	}
}

const testCatalogChangeCap = 4096

func allCatalogKinds(t *testing.T) []keys.Kind {
	t.Helper()
	var out []keys.Kind
	for _, k := range keys.Kinds() {
		if k.Catalog() {
			out = append(out, k)
		}
	}
	if len(out) == 0 {
		t.Fatal("keys.Kinds() returned no catalog kinds")
	}
	return out
}

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var catalogKeyBuilders = keys.NewTable(keys.Cases[func(uint64) []byte]{
	TableRow:          nil,
	IndexEntry:        nil,
	UniqueEntry:       nil,
	AutoIncrement:     nil,
	IdempotencyKey:    nil,
	Job:               nil,
	StatementStats:    nil,
	Descriptor:        func(id uint64) []byte { return keyspace.DescriptorKey(ids.ObjectID(id)) },
	Name:              func(id uint64) []byte { return keyspace.NameKey(1, fmt.Sprintf("t%d", id)) },
	IdCounter:         func(uint64) []byte { return keyspace.IdCounterKey() },
	ConsumerState:     nil,
	Role:              func(id uint64) []byte { return fmt.Appendf(keys.Role.Tag(), "%04d", id) },
	Grant:             func(id uint64) []byte { return fmt.Appendf(keys.Grant.Tag(), "%04d", id) },
	Token:             func(id uint64) []byte { return keyspace.TokenKey(ids.ObjectID(id)) },
	Issuer:            func(id uint64) []byte { return keyspace.IssuerKey(ids.ObjectID(id)) },
	TokenHash:         func(id uint64) []byte { return fmt.Appendf(keys.TokenHash.Tag(), "%04d", id) },
	ClusterState:      nil,
	StreamEnd:         nil,
	ColumnarPart:      nil,
	ColumnarWatermark: nil,
	ShardMap:          nil,
	RowIdCounter:      nil,
	RowIdMap:          nil,
	ColumnarMark:      nil,
	StreamEvent:       nil,
	StreamMeta:        nil,
	ScheduleState:     nil,
	TenantFence:       nil,
	OutboxMeta:        nil,
	OutboxPayload:     nil,
	InboxDedup:        nil,
	RetiredDedup:      nil,
	ControlState:      func(uint64) []byte { return keyspace.ControlStateKey() },
	DatabaseId:        nil,
	TenantStats:       nil,
	JobProgress:       nil,
	TenantJob:         nil,
	TableJobLease:     nil,
	ActiveDmlJob:      nil,
	JobData:           nil,
	RowCell:           nil,
	StampSigningKey:   nil,
	EventEntry:        nil,
	EventMeta:         nil,
})

func catalogKeyFor(k keys.Kind, id uint64) []byte {
	if fn := catalogKeyBuilders.Get(k); fn != nil {
		return fn(id)
	}
	return fmt.Appendf(k.Tag(), "%04d", id)
}

func equalKeySlices(got, want [][]byte) bool {
	return slices.EqualFunc(got, want, bytes.Equal)
}

func TestCatalogChangesPartialEntryEvictionAndCopies(t *testing.T) {
	m := newMachine(t)
	ts := t0
	next := func() time.Time {
		ts = ts.Add(time.Microsecond)
		return ts
	}

	pre := keyspace.DescriptorKey(1)
	e0 := keyspace.DescriptorKey(2)
	e1 := keyspace.DescriptorKey(3)
	e2 := keyspace.DescriptorKey(4)
	evictPre := keyspace.DescriptorKey(5)
	evictE0 := keyspace.DescriptorKey(6)

	// Entry 1: 1 key (pre).
	applyAll(t, m, entry{next(), []logentry.Mutation{logentry.TablePut{Key: pre, Value: []byte("p")}}})
	// Entry 2 (E): 3 keys (e0, e1, e2).
	applyAll(t, m, entry{next(), []logentry.Mutation{
		logentry.TablePut{Key: e0, Value: []byte("0")},
		logentry.TablePut{Key: e1, Value: []byte("1")},
		logentry.TablePut{Key: e2, Value: []byte("2")},
	}})
	// Entry 3: 4092 keys filling the ring to exactly 4096 slots.
	const fillCount = testCatalogChangeCap - 4
	fillKeys := make([][]byte, fillCount)
	fillMuts := make([]logentry.Mutation, fillCount)
	for i := range fillCount {
		k := keyspace.DescriptorKey(ids.ObjectID(100 + i))
		fillKeys[i] = k
		fillMuts[i] = logentry.TablePut{Key: k, Value: []byte("f")}
	}
	applyAll(t, m, entry{next(), fillMuts})

	v3 := view(t, m)
	wantAll := slices.Concat([][]byte{pre, e0, e1, e2}, fillKeys)
	got3, ok := v3.CatalogChangesSince(0)
	if !ok || !equalKeySlices(got3, wantAll) {
		t.Fatalf("at LSN 3: ok=%t len=%d want %d", ok, len(got3), len(wantAll))
	}
	// Mutating a returned key slice must not affect subsequent reads.
	saved := bytes.Clone(got3[0])
	got3[0][0] ^= 0xff
	got3Again, ok := v3.CatalogChangesSince(0)
	if !ok || !bytes.Equal(got3Again[0], saved) {
		t.Fatalf("returned slice aliased internal ring: got %x want %x", got3Again[0], saved)
	}
	if got, ok := v3.CatalogChangesSince(v3.LSN() + 1); ok || got != nil {
		t.Fatalf("from > LSN returned (%v, %t), want (nil, false)", got, ok)
	}
	if got, ok := v3.CatalogChangesSince(v3.LSN()); !ok || got != nil {
		t.Fatalf("from == LSN returned (%v, %t), want (nil, true)", got, ok)
	}
	closeView(t, v3)

	// Entry 4: evicts pre (LSN 1), so floor == 1 while all of entry 2 remains.
	applyAll(t, m, entry{next(), []logentry.Mutation{logentry.TablePut{Key: evictPre, Value: []byte("x")}}})
	v4 := view(t, m)
	if _, ok := v4.CatalogChangesSince(0); ok {
		t.Fatal("at LSN 4: CatalogChangesSince(0) = ok, want false")
	}
	wantFrom1 := slices.Concat([][]byte{e0, e1, e2}, fillKeys, [][]byte{evictPre})
	if got, ok := v4.CatalogChangesSince(1); !ok || !equalKeySlices(got, wantFrom1) {
		t.Fatalf("at LSN 4: CatalogChangesSince(1) ok=%t len=%d want %d", ok, len(got), len(wantFrom1))
	}
	closeView(t, v4)

	// Entry 5: evicts only e0 of entry 2 (E = 2), leaving e1 and e2 in the ring.
	// floor becomes 2, so from = E - 1 = 1 returns false while from = E = 2
	// returns all keys of entries 3..5 in chronological order.
	applyAll(t, m, entry{next(), []logentry.Mutation{logentry.TablePut{Key: evictE0, Value: []byte("y")}}})
	v5 := view(t, m)
	defer closeView(t, v5)
	if _, ok := v5.CatalogChangesSince(1); ok {
		t.Fatal("at LSN 5: CatalogChangesSince(E-1=1) = ok, want false after partial eviction of E=2")
	}
	wantFrom2 := slices.Concat(fillKeys, [][]byte{evictPre, evictE0})
	if got, ok := v5.CatalogChangesSince(2); !ok || !equalKeySlices(got, wantFrom2) {
		t.Fatalf("at LSN 5: CatalogChangesSince(E=2) ok=%t len=%d want %d", ok, len(got), len(wantFrom2))
	}
	wantFrom3 := [][]byte{evictPre, evictE0}
	if got, ok := v5.CatalogChangesSince(3); !ok || !equalKeySlices(got, wantFrom3) {
		t.Fatalf("at LSN 5: CatalogChangesSince(3) = (%x, %t), want (%x, true)", got, ok, wantFrom3)
	}
	if got, ok := v5.CatalogChangesSince(4); !ok || !equalKeySlices(got, [][]byte{evictE0}) {
		t.Fatalf("at LSN 5: CatalogChangesSince(4) = (%x, %t), want ([%x], true)", got, ok, evictE0)
	}
}

func TestCatalogChangesDataRangeDeleteDoesNotResetFloor(t *testing.T) {
	m := newMachine(t)
	c1 := keyspace.DescriptorKey(1)
	c2 := keyspace.NameKey(1, "t")
	applyAll(t, m,
		entry{t0, []logentry.Mutation{logentry.TablePut{Key: c1, Value: []byte("1")}}},
		entry{t0.Add(time.Microsecond), []logentry.Mutation{logentry.TablePut{Key: c2, Value: []byte("2")}}},
		entry{t0.Add(2 * time.Microsecond), []logentry.Mutation{logentry.TableDeleteRange{Lower: keys.TableRow.Tag(), Upper: keys.TableRow.End()}}},
		entry{t0.Add(3 * time.Microsecond), []logentry.Mutation{logentry.TableDeleteRange{Lower: keys.ConsumerState.Tag(), Upper: keys.ConsumerState.End()}}},
		// Covers consumer_state (0x0b) and unused gap (0x0c), stopping before role (0x0d).
		entry{t0.Add(4 * time.Microsecond), []logentry.Mutation{logentry.TableDeleteRange{Lower: keys.ConsumerState.Tag(), Upper: keys.Role.Tag()}}},
	)
	v := view(t, m)
	defer closeView(t, v)
	if got, ok := v.CatalogChangesSince(0); !ok || !equalKeySlices(got, [][]byte{c1, c2}) {
		t.Fatalf("CatalogChangesSince(0) = (%x, %t), want ([%x %x], true)", got, ok, c1, c2)
	}
	if got, ok := v.CatalogChangesSince(1); !ok || !equalKeySlices(got, [][]byte{c2}) {
		t.Fatalf("CatalogChangesSince(1) = (%x, %t), want ([%x], true)", got, ok, c2)
	}
}

func TestCatalogChangesAllCatalogKindsAndRangeResets(t *testing.T) {
	kinds := allCatalogKinds(t)
	m := newMachine(t)
	ts := t0
	next := func() time.Time {
		ts = ts.Add(time.Microsecond)
		return ts
	}

	var want [][]byte
	for i, k := range kinds {
		key := catalogKeyFor(k, uint64(i+1))
		applyAll(t, m, entry{next(), []logentry.Mutation{logentry.TablePut{Key: key, Value: []byte("v")}}})
		want = append(want, key)
	}
	for i, k := range kinds {
		key := catalogKeyFor(k, uint64(i+1))
		applyAll(t, m, entry{next(), []logentry.Mutation{logentry.TableDelete{Key: key}}})
		want = append(want, key)
	}
	v := view(t, m)
	if got, ok := v.CatalogChangesSince(0); !ok || !equalKeySlices(got, want) {
		t.Fatalf("point mutations across all catalog kinds: ok=%t got=%x want=%x", ok, got, want)
	}
	closeView(t, v)

	for _, k := range kinds {
		t.Run("range_delete/"+k.Name(), func(t *testing.T) {
			rm := newMachine(t)
			seed := keyspace.DescriptorKey(1)
			applyAll(t, rm,
				entry{t0, []logentry.Mutation{logentry.TablePut{Key: seed, Value: []byte("s")}}},
				entry{t0.Add(time.Microsecond), []logentry.Mutation{logentry.TableDeleteRange{Lower: k.Tag(), Upper: k.End()}}},
			)
			rv := view(t, rm)
			defer closeView(t, rv)
			if _, ok := rv.CatalogChangesSince(0); ok {
				t.Fatalf("CatalogChangesSince(0) = ok after range delete on %s", k.Name())
			}
			if _, ok := rv.CatalogChangesSince(1); ok {
				t.Fatalf("CatalogChangesSince(1) = ok after range delete on %s", k.Name())
			}
			if got, ok := rv.CatalogChangesSince(2); !ok || got != nil {
				t.Fatalf("CatalogChangesSince(2) = (%v, %t), want (nil, true)", got, ok)
			}
		})
	}
}

func TestCatalogChangesSingleEntryCapBoundary(t *testing.T) {
	m := newMachine(t)
	exact := make([][]byte, testCatalogChangeCap)
	exactMuts := make([]logentry.Mutation, testCatalogChangeCap)
	for i := range testCatalogChangeCap {
		k := keyspace.DescriptorKey(ids.ObjectID(i + 1))
		exact[i] = k
		exactMuts[i] = logentry.TablePut{Key: k, Value: []byte("v")}
	}
	applyAll(t, m, entry{t0, exactMuts})
	v1 := view(t, m)
	if got, ok := v1.CatalogChangesSince(0); !ok || !equalKeySlices(got, exact) {
		t.Fatalf("4096-key entry: ok=%t len=%d want %d", ok, len(got), len(exact))
	}
	closeView(t, v1)

	overflowMuts := append(slices.Clone(exactMuts), logentry.TablePut{Key: keyspace.DescriptorKey(testCatalogChangeCap + 1), Value: []byte("o")})
	applyAll(t, m, entry{t0.Add(time.Microsecond), overflowMuts})
	v2 := view(t, m)
	defer closeView(t, v2)
	if _, ok := v2.CatalogChangesSince(0); ok {
		t.Fatal("4097-key entry: CatalogChangesSince(0) = ok, want false")
	}
	if _, ok := v2.CatalogChangesSince(1); ok {
		t.Fatal("4097-key entry: CatalogChangesSince(1) = ok, want false")
	}
	if got, ok := v2.CatalogChangesSince(2); !ok || got != nil {
		t.Fatalf("4097-key entry: CatalogChangesSince(2) = (%v, %t), want (nil, true)", got, ok)
	}
}

func TestCatalogChangesReopenAndInstallSnapshotResetFloor(t *testing.T) {
	t.Run("reopen", func(t *testing.T) {
		fsys := vfs.NewMem()
		m, _ := openMachine(t, fsys, smallSegments)
		c1 := keyspace.DescriptorKey(1)
		c2 := keyspace.DescriptorKey(2)
		applyAll(t, m,
			entry{t0, []logentry.Mutation{logentry.TablePut{Key: c1, Value: []byte("1")}}},
			entry{t0.Add(time.Microsecond), []logentry.Mutation{logentry.TablePut{Key: c2, Value: []byte("2")}}},
		)
		if err := m.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		reopened, _ := openMachine(t, fsys, smallSegments)
		vr := view(t, reopened)
		if _, ok := vr.CatalogChangesSince(0); ok {
			t.Fatal("after reopen: CatalogChangesSince(0) = ok, want false")
		}
		if _, ok := vr.CatalogChangesSince(1); ok {
			t.Fatal("after reopen: CatalogChangesSince(1) = ok, want false")
		}
		if got, ok := vr.CatalogChangesSince(2); !ok || got != nil {
			t.Fatalf("after reopen: CatalogChangesSince(2) = (%v, %t), want (nil, true)", got, ok)
		}
		closeView(t, vr)

		c3 := keyspace.DescriptorKey(3)
		applyAll(t, reopened, entry{t0.Add(2 * time.Microsecond), []logentry.Mutation{logentry.TablePut{Key: c3, Value: []byte("3")}}})
		v3 := view(t, reopened)
		defer closeView(t, v3)
		if _, ok := v3.CatalogChangesSince(1); ok {
			t.Fatal("after reopen+apply: CatalogChangesSince(1) = ok, want false")
		}
		if got, ok := v3.CatalogChangesSince(2); !ok || !equalKeySlices(got, [][]byte{c3}) {
			t.Fatalf("after reopen+apply: CatalogChangesSince(2) = (%x, %t), want ([%x], true)", got, ok, c3)
		}
	})

	for _, withHook := range []bool{false, true} {
		name := "install_snapshot"
		if withHook {
			name = "install_snapshot_with"
		}
		t.Run(name, func(t *testing.T) {
			src, _ := buildSource(t, vfs.NewMem())
			snap := takeSnapshot(t, src)
			dst, _ := buildLagging(t, vfs.NewMem())
			applyAll(t, dst, entry{t0.Add(time.Second), []logentry.Mutation{logentry.TablePut{Key: keyspace.DescriptorKey(1), Value: []byte("d")}}})

			var hookRan bool
			if withHook {
				err := dst.InstallSnapshotWith(snap, func(held *statemachine.View) error {
					hookRan = true
					if _, ok := held.CatalogChangesSince(0); ok {
						return errors.New("beforePublish held View: CatalogChangesSince(0) = ok, want false")
					}
					if _, ok := held.CatalogChangesSince(held.LSN() - 1); ok {
						return errors.New("beforePublish held View: CatalogChangesSince(LSN-1) = ok, want false")
					}
					if got, ok := held.CatalogChangesSince(held.LSN()); !ok || got != nil {
						return fmt.Errorf("beforePublish held View: CatalogChangesSince(LSN) = (%v, %t), want (nil, true)", got, ok)
					}
					return nil
				})
				if err != nil {
					t.Fatalf("InstallSnapshotWith: %v", err)
				}
				if !hookRan {
					t.Fatal("beforePublish hook did not run")
				}
			} else {
				if err := dst.InstallSnapshot(snap); err != nil {
					t.Fatalf("InstallSnapshot: %v", err)
				}
			}

			at := snap.LSN()
			v := view(t, dst)
			if _, ok := v.CatalogChangesSince(0); ok {
				t.Fatal("after install: CatalogChangesSince(0) = ok, want false")
			}
			if _, ok := v.CatalogChangesSince(at - 1); ok {
				t.Fatalf("after install: CatalogChangesSince(%d) = ok, want false", at-1)
			}
			if got, ok := v.CatalogChangesSince(at); !ok || got != nil {
				t.Fatalf("after install: CatalogChangesSince(%d) = (%v, %t), want (nil, true)", at, got, ok)
			}
			closeView(t, v)

			post := keyspace.DescriptorKey(9)
			applyAll(t, dst, entry{t0.Add(20 * time.Second), []logentry.Mutation{logentry.TablePut{Key: post, Value: []byte("p")}}})
			vp := view(t, dst)
			defer closeView(t, vp)
			if _, ok := vp.CatalogChangesSince(at - 1); ok {
				t.Fatalf("after install+apply: CatalogChangesSince(%d) = ok, want false", at-1)
			}
			if got, ok := vp.CatalogChangesSince(at); !ok || !equalKeySlices(got, [][]byte{post}) {
				t.Fatalf("after install+apply: CatalogChangesSince(%d) = (%x, %t), want ([%x], true)", at, got, ok, post)
			}
		})
	}
}

// TestCatalogChangesConcurrentWithApply exercises concurrent View opens and
// CatalogChangesSince calls against Machine.Apply across point mutations,
// ring wraparound evictions, and catalog range deletes.
func TestCatalogChangesConcurrentWithApply(t *testing.T) {
	const readers = 4
	descKeys := make([][]byte, 8)
	nameKeys := make([][]byte, 8)
	for i := range 8 {
		descKeys[i] = keyspace.DescriptorKey(ids.ObjectID(i + 1))
		nameKeys[i] = keyspace.NameKey(1, fmt.Sprintf("t%d", i))
	}

	var entries [][]byte
	model := map[string]string{}
	modelAt := []map[string]string{maps.Clone(model)}
	addEntry := func(muts ...logentry.Mutation) {
		lsn := len(entries) + 1
		entries = append(entries, mustEncode(t, logentry.Entry{
			LeaderTime: ids.StampOf(t0.Add(time.Duration(lsn) * time.Microsecond)),
			Mutations:  muts,
		}))
		for _, mut := range muts {
			switch mut := mut.(type) {
			case logentry.TablePut:
				if logentry.ChangesCatalog(mut) {
					model[string(mut.Key)] = string(mut.Value)
				}
			case logentry.TableDelete:
				if logentry.ChangesCatalog(mut) {
					delete(model, string(mut.Key))
				}
			case logentry.TableDeleteRange:
				if logentry.ChangesCatalog(mut) {
					lo, hi := string(mut.Lower), string(mut.Upper)
					maps.DeleteFunc(model, func(k, _ string) bool {
						return k >= lo && k < hi
					})
				}
			case logentry.StreamAppend, logentry.StreamDelete:
			}
		}
		modelAt = append(modelAt, maps.Clone(model))
	}
	burst := func(pool [][]byte, n int, tag string) []logentry.Mutation {
		muts := make([]logentry.Mutation, n)
		for i := range n {
			muts[i] = logentry.TablePut{Key: pool[i%len(pool)], Value: fmt.Appendf(nil, "%s-%d", tag, i)}
		}
		return muts
	}

	// Point puts and deletes interleaved with a data-only write.
	for i := range 8 {
		addEntry(
			logentry.TablePut{Key: descKeys[i], Value: fmt.Appendf(nil, "d%d", i)},
			logentry.TablePut{Key: nameKeys[i], Value: fmt.Appendf(nil, "n%d", i)},
			logentry.TablePut{Key: []byte(rowKey), Value: fmt.Appendf(nil, "r%d", i)},
		)
	}
	addEntry(logentry.TableDelete{Key: descKeys[0]}, logentry.TableDelete{Key: nameKeys[1]})
	// Data range delete must not affect the catalog ring.
	addEntry(logentry.TableDeleteRange{Lower: keys.TableRow.Tag(), Upper: keys.TableRow.End()})
	// Two bursts exceed catalogChangeCap to force wraparound and partial eviction.
	addEntry(burst(descKeys, 2100, "w1a")...)
	addEntry(burst(descKeys, 2100, "w1b")...)
	addEntry(logentry.TablePut{Key: descKeys[2], Value: []byte("post-w1")})
	addEntry(logentry.TableDelete{Key: descKeys[3]})
	// Catalog range delete on Name, followed by point writes.
	addEntry(logentry.TableDeleteRange{Lower: keys.Name.Tag(), Upper: keys.Name.End()})
	for i := range 4 {
		addEntry(logentry.TablePut{Key: nameKeys[i], Value: fmt.Appendf(nil, "after-name-%d", i)})
	}
	// Catalog range delete on Descriptor, followed by a second wraparound burst.
	addEntry(logentry.TableDeleteRange{Lower: keys.Descriptor.Tag(), Upper: keys.Descriptor.End()})
	addEntry(burst(nameKeys, 2100, "w2a")...)
	addEntry(burst(nameKeys, 2100, "w2b")...)
	for i := range 4 {
		addEntry(logentry.TablePut{Key: descKeys[i], Value: fmt.Appendf(nil, "final-d%d", i)})
		addEntry(logentry.TableDelete{Key: nameKeys[i]})
	}

	catalogInErr := func(v *statemachine.View) (map[string]string, error) {
		got := map[string]string{}
		if err := v.Scan(nil, nil, func(key, value []byte) error {
			if logentry.ChangesCatalog(logentry.TableDelete{Key: key}) {
				got[string(key)] = string(value)
			}
			return nil
		}); err != nil {
			return nil, fmt.Errorf("Scan at LSN %d: %w", v.LSN(), err)
		}
		return got, nil
	}
	applyDelta := func(v *statemachine.View, base map[string]string, delta [][]byte) (map[string]string, error) {
		out := maps.Clone(base)
		for _, k := range delta {
			val, found, err := v.Get(k)
			if err != nil {
				return nil, fmt.Errorf("Get(%x) at LSN %d: %w", k, v.LSN(), err)
			}
			if found {
				out[string(k)] = string(val)
			} else {
				delete(out, string(k))
			}
		}
		return out, nil
	}

	m := newMachine(t)
	finalLSN := logentry.LSN(len(entries))
	ready := make(chan struct{})
	var writerDone atomic.Bool

	err := testworkers.Start(1+readers, func(i int) error {
		if i == 0 {
			defer writerDone.Store(true)
			for range readers {
				<-ready
			}
			for n, data := range entries {
				if err := m.Apply(logentry.LSN(n+1), data); err != nil {
					return fmt.Errorf("Apply(%d): %w", n+1, err)
				}
			}
			return nil
		}
		ready <- struct{}{}
		proj := map[string]string{}
		var projLSN logentry.LSN
		for {
			v, err := m.Views().View()
			if err != nil {
				return err
			}
			at := v.LSN()
			checkErr := func() error {
				want := modelAt[at]
				full, err := catalogInErr(v)
				if err != nil {
					return err
				}
				if !maps.Equal(full, want) {
					return fmt.Errorf("LSN %d: full scan mismatch", at)
				}
				if got, ok := v.CatalogChangesSince(at); !ok || got != nil {
					return fmt.Errorf("LSN %d: CatalogChangesSince(at) = (%x, %t), want (nil, true)", at, got, ok)
				}
				if delta, ok := v.CatalogChangesSince(projLSN); ok {
					next, err := applyDelta(v, proj, delta)
					if err != nil {
						return err
					}
					if !maps.Equal(next, want) {
						return fmt.Errorf("LSN %d: incremental delta from %d diverged from KV state", at, projLSN)
					}
					proj = next
				} else {
					proj = full
				}
				projLSN = at
				for _, from := range []logentry.LSN{0, at / 2, at - 1} {
					if at == 0 || from > at {
						continue
					}
					if delta, ok := v.CatalogChangesSince(from); ok {
						rebuilt, err := applyDelta(v, modelAt[from], delta)
						if err != nil {
							return err
						}
						if !maps.Equal(rebuilt, want) {
							return fmt.Errorf("LSN %d: delta from %d diverged from KV state", at, from)
						}
					}
				}
				return nil
			}()
			cerr := v.Close()
			if err := errors.Join(checkErr, cerr); err != nil {
				return err
			}
			if at == finalLSN || writerDone.Load() {
				return nil
			}
		}
	}).Wait()
	if err != nil {
		t.Fatal(err)
	}
}
