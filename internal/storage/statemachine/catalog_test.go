package statemachine_test

import (
	"errors"
	"fmt"
	"maps"
	"strconv"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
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
