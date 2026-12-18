package queryprocessor

import (
	"bytes"
	"sync"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
)

// rowReads is the State Machine as the Query Processor asks it, which
// counts the scans of the rows of one table in its views.
type rowReads struct {
	Storage

	mu     sync.Mutex
	prefix []byte
	scans  int
}

// countRowReads counts the scans of the rows of the table name from now on.
func countRowReads(t *testing.T, l *Processor, name string) *rowReads {
	t.Helper()
	s := &rowReads{Storage: l.storage, prefix: tablekey.TableRowGroupSpan(tableOf(t, l, name).ID).Start}
	l.storage = s
	return s
}

// count returns the number of the scans since the last call.
func (s *rowReads) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.scans
	s.scans = 0
	return n
}

func (s *rowReads) View() (View, error) {
	v, err := s.Storage.View()
	if err != nil {
		return nil, err
	}
	return rowReadsView{View: v, s: s}, nil
}

// rowReadsView is a view of a rowReads.
type rowReadsView struct {
	View
	s *rowReads
}

func (v rowReadsView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	if bytes.HasPrefix(lower, v.s.prefix) {
		v.s.mu.Lock()
		v.s.scans++
		v.s.mu.Unlock()
	}
	return v.View.Scan(lower, upper, fn)
}

// A statement follows each path of a row once: the terms and the items of
// one row that read through one path, as i.customer.name and
// i.customer.address do, and the steps of a chain through it, read the row
// of the path once for the row. So a statement reads the row of a path at
// most once for each row where the path begins.
func TestAPathReadsItsRowOnceForEachRow(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l,
		step("CREATE TABLE orgs (id INT64, name STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE customers (id INT64, name STRING, address Struct(city STRING), org_id INT64, PRIMARY KEY (id), LINK org (org_id) TO orgs)"),
		step("CREATE TABLE invoices (id INT64, customer_id INT64, PRIMARY KEY (id), LINK customer (customer_id) TO customers)"),
	)
	batch(t, l,
		step("INSERT INTO orgs (id, name) VALUES (100, 'acme')"),
		step("INSERT INTO customers (id, name, address, org_id) VALUES (1, 'ann', STRUCT('kyoto'), 100), (2, 'bob', STRUCT('osaka'), 100)"),
		step("INSERT INTO invoices (id, customer_id) VALUES (10, 1), (11, 2), (12, 1), (13, 2)"),
	)
	reads := countRowReads(t, l, "customers")
	res := query(t, l, "SELECT i.customer.name AS name, i.customer.address.city AS city, i.customer.org.name AS org FROM invoices AS i WHERE i.customer.name <> '' AND i.customer.org.name <> ''")
	if got := reads.count(); len(res.Rows) != 4 || got > len(res.Rows) {
		t.Errorf("the statement returns %d rows, and reads the rows of customers %d times, want 4 rows and at most one read for each", len(res.Rows), got)
	}
}
