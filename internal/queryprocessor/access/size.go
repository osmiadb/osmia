package access

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Size is the amount of the data of a table, or of one tenant of a table.
// The functions that measure it read every key of what they measure, so
// their time grows with the data.
type Size struct {
	// Rows is the number of the rows.
	Rows uint64
	// Bytes is the bytes of the keys and of the values of the rows, of the
	// entries of the indexes and of the unique constraints, and of the
	// counters of the AUTO_INCREMENT columns, as the KV Store holds them
	// before compression.
	Bytes uint64
}

// TableSize returns the size of the table t, with the rows of every tenant.
// It reads the keys with look, and each key passes its turn through acct.
func TableSize(look catalog.Scan, acct *account.Statement, t *catalog.Table) (Size, error) {
	var s Size
	// The first span of TableSpans holds the rows.
	for i, span := range catalog.TableSpans(t.ID) {
		err := look(span.Start, span.End, func(key, value []byte) error {
			if i == 0 {
				s.Rows++
			}
			n := len(key) + len(value)
			s.Bytes += uint64(n)
			return acct.Pass(n)
		})
		if err != nil {
			return Size{}, err
		}
	}
	return s, nil
}

// TenantSizes calls fn with the tenant ID of each tenant that has rows in
// the table t, which has a tenant column, and the size of the tenant in t,
// in the order of the keys of the rows. When id is not the zero ID, it
// calls fn for the tenant id alone, when the tenant has rows. It reads the
// keys with look, and each key passes its turn through acct. It stops at
// the first error of fn, and returns it.
//
// The keys of the rows have the tenant ID before the primary key, so the
// rows of a tenant are next to each other. TenantSizes measures the entries
// and the counters of a tenant when it reaches the end of its rows, and
// holds nothing for the tenants before it.
func TenantSizes(look catalog.Scan, acct *account.Statement, t *catalog.Table, id tenant.Key, fn func(id string, s Size) error) error {
	scope := keyspace.AllTenants()
	if s, ok := id.Get(); ok {
		scope = keyspace.ForTenant(ids.TenantTypeID(id.TypeID()), s).Scope()
	}
	rows, err := tablekey.TableRowSpan(t.ID, scope)
	if err != nil {
		return err
	}
	var (
		cur  keyspace.Tenant
		size Size
		have bool
	)
	end := func() error {
		if !have {
			return nil
		}
		have = false
		more, err := tenantExtra(look, acct, t, cur)
		if err != nil {
			return err
		}
		size.Bytes += more
		s, _ := cur.ID()
		return fn(s, size)
	}
	err = look(rows.Start, rows.End, func(key, value []byte) error {
		_, kt, _, err := tablekey.DecodeTableRowPrefix(key, ids.TenantTypeID(t.TenantTypeID()))
		if err != nil {
			return err
		}
		if !have || kt != cur {
			if err := end(); err != nil {
				return err
			}
			cur, size, have = kt, Size{}, true
		}
		n := len(key) + len(value)
		size.Rows++
		size.Bytes += uint64(n)
		return acct.Pass(n)
	})
	if err != nil {
		return err
	}
	return end()
}

// tenantExtra returns the bytes of the index entries, of the unique
// entries, of the row ID map, and of the counters of the tenant kt in the
// table t.
func tenantExtra(look catalog.Scan, acct *account.Statement, t *catalog.Table, kt keyspace.Tenant) (uint64, error) {
	spans, err := tenantKeySpans(t, kt)
	if err != nil {
		return 0, err
	}
	// The first span holds the rows, which the caller measures.
	spans = spans[1:]
	for _, c := range t.Columns {
		if !c.AutoIncrement {
			continue
		}
		counters, err := tablekey.AutoIncrementSpan(t.ID, c.ID, kt.Scope())
		if err != nil {
			return 0, err
		}
		spans = append(spans, counters)
	}
	rowIDCounter, err := tablekey.RowIdCounterSpan(t.ID, kt.Scope())
	if err != nil {
		return 0, err
	}
	spans = append(spans, rowIDCounter)
	var bytes uint64
	for _, span := range spans {
		err := look(span.Start, span.End, func(key, value []byte) error {
			n := len(key) + len(value)
			bytes += uint64(n)
			return acct.Pass(n)
		})
		if err != nil {
			return 0, err
		}
	}
	return bytes, nil
}
