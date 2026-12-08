package exec

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// followed is the last row that a path of a statement read: the primary key
// values and tenant ID that named it, the row, and whether the target had it.
// held holds the row in the working memory of the statement while the
// statement keeps it.
type followed struct {
	key    []types.Value
	tenant string
	row    []types.Value
	found  bool
	held   *account.Statement
}

// sameKey reports whether a and b hold identical primary key values.
func sameKey(a, b []types.Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !types.Identical(a[i], b[i]) {
			return false
		}
	}
	return true
}

// Follow returns the row that the primary key values key name in the target of
// the path p, as bind.QueryRunner says. It reads the row by the primary key of
// the target: a read of one key, which the transaction records, in the tenant
// of the transaction, or in tenantID when the statement reads a TENANT KEY
// target across tenants. The statement keeps the last row of each path, also
// for its subqueries, so the expressions of one row that follow one path read
// it once, and a later row with the same key reads nothing. The kept row
// counts in the working memory of the statement.
func (r *run) Follow(p *bind.Path, key []types.Value, tenantID string) ([]types.Value, bool, error) {
	last := r.followed[p.Index]
	if last != nil && last.tenant == tenantID && sameKey(last.key, key) {
		return last.row, last.found, nil
	}
	t := p.Target.Table
	if t.EveryTenant() {
		if tenantID == "" {
			return nil, false, fmt.Errorf("the path %s reads the table %s of every tenant with no tenant ID", p.Name, t.Name)
		}
		id, err := tenant.Parse(tenantID, "the tenant of a row that the path "+p.Name+" reads")
		if err != nil {
			return nil, false, err
		}
		t.Tenant = id
	}
	cols := make([]access.Column, len(key))
	for i, v := range key {
		cols[i] = access.Column{Equal: [][]types.Value{{v}}}
	}
	rng := access.Range{Key: access.Key{Kind: access.PrimaryKey}, Columns: cols}
	var row []types.Value
	size, found := 0, false
	c := r.claim(pathCursor(p.Index))
	tx, err := r.reader(c)
	if err == nil {
		err = access.Scan(tx, r.acct, t, rng, nil, plan.PathSource(p), func(read access.Row, n int) (bool, error) {
			row, size, found = read.Values, n, true
			return false, nil
		})
	}
	c.release()
	if err != nil {
		return nil, false, err
	}
	if err := r.acct.Pass(size); err != nil {
		return nil, false, err
	}
	if last == nil {
		last = &followed{held: r.acct.Scope()}
		r.followed[p.Index] = last
	}
	last.held.Release()
	last.key, last.tenant, last.row, last.found = nil, "", nil, false
	if err := last.held.Hold(access.RowMemorySize(size, row)); err != nil {
		return nil, false, err
	}
	last.key, last.tenant, last.row, last.found = slices.Clone(key), tenantID, row, found
	return row, found, nil
}

// forget drops the rows that the statement keeps of its paths, after it
// writes: a later step of a path reads the row again, with the writes of
// the statement.
func (r *run) forget() {
	for i, last := range r.followed {
		last.held.Release()
		delete(r.followed, i)
	}
}
