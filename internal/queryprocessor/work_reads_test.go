package queryprocessor

import (
	"bytes"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type workReads struct {
	cursorKeys   uint64
	pointGets    uint64
	streamEvents uint64
	emptySeeks   uint64
}

func (r workReads) total() uint64 {
	return r.cursorKeys + r.pointGets
}

type workReadStorage struct {
	Storage
	cursorKeys   atomic.Uint64
	pointGets    atomic.Uint64
	streamEvents atomic.Uint64
	emptySeeks   atomic.Uint64
}

func (s *workReadStorage) reset() {
	s.cursorKeys.Store(0)
	s.pointGets.Store(0)
	s.streamEvents.Store(0)
	s.emptySeeks.Store(0)
}

func (s *workReadStorage) counts() workReads {
	return workReads{
		cursorKeys:   s.cursorKeys.Load(),
		pointGets:    s.pointGets.Load(),
		streamEvents: s.streamEvents.Load(),
		emptySeeks:   s.emptySeeks.Load(),
	}
}

func (s *workReadStorage) View() (View, error) {
	v, err := s.Storage.View()
	if err != nil {
		return nil, err
	}
	return workReadView{View: v, s: s}, nil
}

type workReadView struct {
	View
	s *workReadStorage
}

func (v workReadView) countScan(
	scan func(lower, upper []byte, fn func(key, value []byte) error) error,
	lower, upper []byte,
	fn func(key, value []byte) error,
) error {
	var seen uint64
	err := scan(lower, upper, func(key, value []byte) error {
		seen++
		v.s.cursorKeys.Add(1)
		return fn(key, value)
	})
	if err == nil && seen == 0 {
		v.s.emptySeeks.Add(1)
	}
	return err
}

func (v workReadView) Get(key []byte) ([]byte, bool, error) {
	if !bytes.HasPrefix(key, keys.Descriptor.Tag()) {
		v.s.pointGets.Add(1)
	}
	return v.View.Get(key)
}

func (v workReadView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.countScan(v.View.Scan, lower, upper, fn)
}

func (v workReadView) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.countScan(v.View.ScanReverse, lower, upper, fn)
}

func (v workReadView) Cursor() (cursor.RangeCursor, error) {
	c, err := v.View.Cursor()
	if err != nil {
		return nil, err
	}
	return workReadCursor{RangeCursor: c, v: v}, nil
}

func (v workReadView) StreamEvent(id logentry.StreamID, pos uint64) ([]byte, error) {
	v.s.streamEvents.Add(1)
	return v.View.StreamEvent(id, pos)
}

// Columnar hides any columnar projection so column parts cannot bypass cursors.
func (v workReadView) Columnar() (colpart.State, bool) {
	return nil, false
}

type workReadCursor struct {
	cursor.RangeCursor
	v workReadView
}

func (c workReadCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.v.countScan(c.RangeCursor.Scan, lower, upper, fn)
}

func (c workReadCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.v.countScan(c.RangeCursor.ScanReverse, lower, upper, fn)
}

func seedWorkReadItems(t *testing.T, rowCount int) (*Processor, *workReadStorage) {
	t.Helper()
	p := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, p, step("CREATE TABLE items (id INT64, u INT64, v INT64, PRIMARY KEY (id), UNIQUE (u), INDEX (v))"))
	const chunkSize = 100
	for start := 1; start <= rowCount; start += chunkSize {
		end := min(start+chunkSize-1, rowCount)
		var b strings.Builder
		b.WriteString("INSERT INTO items (id, u, v) VALUES ")
		for i := start; i <= end; i++ {
			if i > start {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "(%d, %d, %d)", i, i, i)
		}
		batch(t, p, step(b.String()))
	}
	counter := &workReadStorage{Storage: p.storage}
	p.storage = counter
	return p, counter
}

func runWorkReadQuery(t *testing.T, p *Processor, c *workReadStorage, sql string) (exec.Result, workReads) {
	t.Helper()
	c.reset()
	res := query(t, p, sql)
	return res, c.counts()
}

type fakeWorkReadView struct {
	View
	scanKeys    int
	revKeys     int
	hasColumnar bool
}

func (f fakeWorkReadView) Get(key []byte) ([]byte, bool, error) {
	return nil, false, nil
}

func (f fakeWorkReadView) Scan(_, _ []byte, fn func(key, value []byte) error) error {
	for i := range f.scanKeys {
		if err := fn([]byte{byte(i)}, nil); err != nil {
			return err
		}
	}
	return nil
}

func (f fakeWorkReadView) ScanReverse(_, _ []byte, fn func(key, value []byte) error) error {
	for i := range f.revKeys {
		if err := fn([]byte{byte(i)}, nil); err != nil {
			return err
		}
	}
	return nil
}

func (f fakeWorkReadView) Cursor() (cursor.RangeCursor, error) {
	return fakeWorkReadCursor{scanKeys: f.scanKeys, revKeys: f.revKeys}, nil
}

func (f fakeWorkReadView) StreamEvent(_ logentry.StreamID, _ uint64) ([]byte, error) {
	return nil, nil
}

func (f fakeWorkReadView) Columnar() (colpart.State, bool) {
	return nil, f.hasColumnar
}

func (f fakeWorkReadView) Close() error { return nil }

type fakeWorkReadCursor struct {
	scanKeys int
	revKeys  int
}

func (f fakeWorkReadCursor) Scan(_, _ []byte, fn func(key, value []byte) error) error {
	for i := range f.scanKeys {
		if err := fn([]byte{byte(i)}, nil); err != nil {
			return err
		}
	}
	return nil
}

func (f fakeWorkReadCursor) ScanReverse(_, _ []byte, fn func(key, value []byte) error) error {
	for i := range f.revKeys {
		if err := fn([]byte{byte(i)}, nil); err != nil {
			return err
		}
	}
	return nil
}

func (f fakeWorkReadCursor) Close() error { return nil }

func TestWorkReadCounterTracksAllViewMethods(t *testing.T) {
	s := &workReadStorage{}
	v := workReadView{View: fakeWorkReadView{scanKeys: 2, revKeys: 3, hasColumnar: true}, s: s}
	empty := workReadView{View: fakeWorkReadView{hasColumnar: true}, s: s}

	if st, ok := v.Columnar(); ok || st != nil {
		t.Fatalf("Columnar() = (%v, %t), want (nil, false)", st, ok)
	}
	descKey := append(bytes.Clone(keys.Descriptor.Tag()), 1)
	if _, _, err := v.Get(descKey); err != nil {
		t.Fatalf("Get(descriptor): %v", err)
	}
	if _, _, err := v.Get([]byte{0xff, 0x01}); err != nil {
		t.Fatalf("Get(data): %v", err)
	}
	if _, err := v.StreamEvent(1, 0); err != nil {
		t.Fatalf("StreamEvent: %v", err)
	}
	noop := func(_, _ []byte) error { return nil }
	if err := v.Scan(nil, nil, noop); err != nil {
		t.Fatalf("View.Scan: %v", err)
	}
	if err := v.ScanReverse(nil, nil, noop); err != nil {
		t.Fatalf("View.ScanReverse: %v", err)
	}
	if err := empty.Scan(nil, nil, noop); err != nil {
		t.Fatalf("empty View.Scan: %v", err)
	}
	if err := empty.ScanReverse(nil, nil, noop); err != nil {
		t.Fatalf("empty View.ScanReverse: %v", err)
	}
	cur, err := v.Cursor()
	if err != nil {
		t.Fatalf("Cursor: %v", err)
	}
	if err := cur.Scan(nil, nil, noop); err != nil {
		t.Fatalf("Cursor.Scan: %v", err)
	}
	if err := cur.ScanReverse(nil, nil, noop); err != nil {
		t.Fatalf("Cursor.ScanReverse: %v", err)
	}
	emptyCur, err := empty.Cursor()
	if err != nil {
		t.Fatalf("empty Cursor: %v", err)
	}
	if err := emptyCur.Scan(nil, nil, noop); err != nil {
		t.Fatalf("empty Cursor.Scan: %v", err)
	}
	if err := emptyCur.ScanReverse(nil, nil, noop); err != nil {
		t.Fatalf("empty Cursor.ScanReverse: %v", err)
	}
	got := s.counts()
	want := workReads{
		cursorKeys:   10, // (2+3) from View + (2+3) from Cursor
		pointGets:    1,  // excludes descriptor Get
		streamEvents: 1,
		emptySeeks:   4, // View/Cursor x Scan/ScanReverse
	}
	if got != want {
		t.Fatalf("counts = %+v, want %+v", got, want)
	}
}

func TestWorkReadFullScanCountsAllRows(t *testing.T) {
	const rowCount = 2000
	p, counter := seedWorkReadItems(t, rowCount)
	res, reads := runWorkReadQuery(t, p, counter, "SELECT id, v FROM items")
	t.Logf("full scan n=%d: rows=%d reads=%+v", rowCount, len(res.Rows), reads)
	if len(res.Rows) != rowCount {
		t.Fatalf("len(rows) = %d, want %d", len(res.Rows), rowCount)
	}
	if reads.total() < rowCount {
		t.Fatalf("total reads = %d (cursorKeys=%d, pointGets=%d), want >= %d", reads.total(), reads.cursorKeys, reads.pointGets, rowCount)
	}
}

func TestWorkReadNarrowedStaysFlat(t *testing.T) {
	sizes := workmeter.Sizes{Small: 200, Large: 2000}
	cases := []struct {
		name     string
		sql      string
		wantRows int
	}{
		{"PrimaryKeyPoint", "SELECT id, v FROM items WHERE id = 100", 1},
		{"PrimaryKeyRange", "SELECT id, v FROM items WHERE id >= 100 AND id < 105", 5},
		{"UniquePoint", "SELECT id, v FROM items WHERE u = 100", 1},
		{"UniqueRange", "SELECT id, v FROM items WHERE u >= 100 AND u < 105", 5},
		{"IndexPoint", "SELECT id, v FROM items WHERE v = 100", 1},
		{"IndexRange", "SELECT id, v FROM items WHERE v >= 100 AND v < 105", 5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			workmeter.Check(t, "storage reads", sizes, workmeter.Flat{Slack: 2}, func(n int) uint64 {
				p, counter := seedWorkReadItems(t, n)
				res, reads := runWorkReadQuery(t, p, counter, tc.sql)
				if len(res.Rows) == 0 || len(res.Rows) != tc.wantRows {
					t.Fatalf("%s (n=%d): len(rows) = %d, want %d", tc.sql, n, len(res.Rows), tc.wantRows)
				}
				if reads.total() == 0 {
					t.Fatalf("%s (n=%d): total reads = 0", tc.sql, n)
				}
				t.Logf("%s n=%d: rows=%d reads=%+v", tc.name, n, len(res.Rows), reads)
				return reads.total()
			})
		})
	}
}

func TestWorkReadUnnarrowedControlGrows(t *testing.T) {
	sizes := workmeter.Sizes{Small: 200, Large: 2000}
	const sql = "SELECT id, v FROM items WHERE v % 10000 = 1"

	pSmall, cSmall := seedWorkReadItems(t, sizes.Small)
	resSmall, rSmall := runWorkReadQuery(t, pSmall, cSmall, sql)
	if len(resSmall.Rows) == 0 || rSmall.total() == 0 {
		t.Fatalf("small (n=%d): rows=%d reads=%+v, want > 0 for both", sizes.Small, len(resSmall.Rows), rSmall)
	}

	pLarge, cLarge := seedWorkReadItems(t, sizes.Large)
	resLarge, rLarge := runWorkReadQuery(t, pLarge, cLarge, sql)
	if len(resLarge.Rows) == 0 || rLarge.total() == 0 {
		t.Fatalf("large (n=%d): rows=%d reads=%+v, want > 0 for both", sizes.Large, len(resLarge.Rows), rLarge)
	}

	t.Logf("control %s: n=%d -> %d (%+v), n=%d -> %d (%+v)", sql, sizes.Small, rSmall.total(), rSmall, sizes.Large, rLarge.total(), rLarge)
	if rLarge.total() < 5*rSmall.total() {
		t.Fatalf("control %s: large reads %d < 5 * small reads %d", sql, rLarge.total(), rSmall.total())
	}
}
