package access

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// tenantBatch is the number of tenants read from row ID counters per batch.
const tenantBatch = 128

// TenantEnumerator enumerates the tenants of a tenanted table that may hold
// rows, in TableRow key-prefix order.
//
// Invariants:
//   - Row ID counters are read through LookupRange in batches of tenantBatch,
//     and each batch boundary key is cloned inside the callback before
//     LookupRange returns so cursor buffer reuse cannot corrupt pagination.
//   - Uncommitted table_row puts from tx.Written are merged in sorted,
//     deduplicated TableRow prefix order so tenants inserted inside the
//     current transaction are visible before commit allocates their row ID
//     counters.
//   - When tx.Written reports an overlapping DeleteRange, Each falls back to
//     seeking distinct tenant prefixes directly inside TableRowSpan via
//     LookupRange (one lookup per tenant), skipping deleted tenants and
//     discovering newly written ones.
//   - OCC reads are recorded on TableRowSpan key prefixes rather than on
//     RowIdCounterSpan: Each records the empty gaps before the first tenant,
//     between consecutive tenants, and after the last tenant so a concurrent
//     insert of a new tenant conflicts, while tenants rejected by keep leave
//     no OCC read on their row span. Stopping early from fn or returning an
//     error leaves gaps past the stopped tenant unrecorded.
type TenantEnumerator struct {
	tx       Reader
	acct     *account.Statement
	t        Table
	src      catalog.ReadSource
	all      keyspace.Span
	counters keyspace.Span
	typeID   ids.TenantTypeID
	base     types.Kind
}

type tenantEntry struct {
	prefix []byte
	kt     keyspace.Tenant
}

// NewTenantEnumerator constructs a TenantEnumerator for the tenanted table t.
func NewTenantEnumerator(tx Reader, acct *account.Statement, t Table, src catalog.ReadSource) (TenantEnumerator, error) {
	if !catalog.HasRowIDs(t.Def) {
		return TenantEnumerator{}, fmt.Errorf("a read of the rows of some tenants of the table %d reads the counters of its row IDs, and the table has none", t.Def.ID)
	}
	if !t.Def.HasTenant() {
		return TenantEnumerator{}, fmt.Errorf("a read of the rows of some tenants of the table %d requires a tenant column", t.Def.ID)
	}
	all, err := tablekey.TableRowSpan(t.Def.ID, keyspace.AllTenants())
	if err != nil {
		return TenantEnumerator{}, err
	}
	counters, err := tablekey.RowIdCounterSpan(t.Def.ID, keyspace.AllTenants())
	if err != nil {
		return TenantEnumerator{}, err
	}
	pos, _ := t.Def.ColumnIndex(t.Def.TenantColumn)
	base := t.Def.Columns[pos].Type.ValueType().Kind()
	return TenantEnumerator{
		tx:       tx,
		acct:     acct,
		t:        t,
		src:      src,
		all:      all,
		counters: counters,
		typeID:   ids.TenantTypeID(t.Def.TenantTypeID()),
		base:     base,
	}, nil
}

// ListAll returns every tenant that may have rows in TableRow key-prefix order
// without recording OCC reads. ranged is true when a DeleteRange in the
// transaction overlaps TableRowSpan, in which case no tenants are returned and
// the caller must fall back to reading TableRowSpan directly.
func (e TenantEnumerator) ListAll() (tenants []keyspace.Tenant, ranged bool, err error) {
	written, ranged, err := e.writtenTenants()
	if err != nil || ranged {
		return nil, ranged, err
	}
	err = e.forEachMerged(written, func(te tenantEntry) (bool, error) {
		tenants = append(tenants, te.kt)
		return true, nil
	})
	if err != nil {
		return nil, false, err
	}
	return tenants, false, nil
}

// Each invokes fn with each tenant and its TableRowSpan for which keep returns
// true, in TableRow key-prefix order, recording empty TableRow gaps via
// RecordReadRange. fn returns false to stop enumeration immediately.
func (e TenantEnumerator) Each(keep func(tenant.Key) (bool, error), fn func(kt keyspace.Tenant, rows keyspace.Span) (bool, error)) error {
	gapStart := e.all.Start
	stopped := false
	visit := func(te tenantEntry, rows keyspace.Span) (bool, error) {
		raw, _ := te.kt.ID()
		id, err := tenant.ParseOfKind(uint64(e.typeID), e.base, raw, "the tenant ID of a tenant key")
		if err != nil {
			return false, err
		}
		ok, err := keep(id)
		if err != nil {
			return false, err
		}
		if bytes.Compare(gapStart, rows.Start) < 0 {
			if err := e.tx.RecordReadRange(e.src, gapStart, rows.Start); err != nil {
				return false, err
			}
		}
		gapStart = rows.End
		if !ok {
			return true, nil
		}
		if err := e.acct.Pass(len(rows.Start) + len(rows.End)); err != nil {
			return false, err
		}
		more, err := fn(te.kt, rows)
		if err == nil && !more {
			stopped = true
		}
		return more, err
	}

	written, ranged, err := e.writtenTenants()
	if err != nil {
		return err
	}
	if ranged {
		err = e.forEachFromRows(visit)
	} else {
		err = e.forEachMerged(written, func(te tenantEntry) (bool, error) {
			rows, err := tablekey.TableRowSpan(e.t.Def.ID, te.kt.Scope())
			if err != nil {
				return false, err
			}
			return visit(te, rows)
		})
	}
	if err != nil || stopped {
		return err
	}
	if bytes.Compare(gapStart, e.all.End) < 0 {
		return e.tx.RecordReadRange(e.src, gapStart, e.all.End)
	}
	return nil
}

func (e TenantEnumerator) writtenTenants() (list []tenantEntry, ranged bool, err error) {
	ranged, err = e.tx.Written(e.all.Start, opt.Some(e.all.End), func(key []byte, deleted bool) error {
		if deleted {
			return nil
		}
		_, kt, _, err := tablekey.DecodeTableRowPrefix(key, e.typeID)
		if err != nil {
			return err
		}
		prefix, err := tablekey.TableRowPrefix(e.t.Def.ID, kt)
		if err != nil {
			return err
		}
		if err := e.acct.Pass(len(prefix)); err != nil {
			return err
		}
		list = append(list, tenantEntry{prefix: prefix, kt: kt})
		return nil
	})
	if err != nil || ranged {
		return nil, ranged, err
	}
	slices.SortFunc(list, func(a, b tenantEntry) int { return bytes.Compare(a.prefix, b.prefix) })
	list = slices.CompactFunc(list, func(a, b tenantEntry) bool { return bytes.Equal(a.prefix, b.prefix) })
	return list, false, nil
}

func (e TenantEnumerator) nextCounterBatch(lower []byte, batch []tenantEntry) ([]tenantEntry, opt.Val[[]byte], error) {
	batch = batch[:0]
	var next opt.Val[[]byte]
	err := e.tx.LookupRange(lower, e.counters.End, func(key, _ []byte) error {
		_, kt, err := tablekey.DecodeRowIdCounterKey(key, e.typeID)
		if err != nil {
			return err
		}
		prefix, err := tablekey.TableRowPrefix(e.t.Def.ID, kt)
		if err != nil {
			return err
		}
		batch = append(batch, tenantEntry{prefix: prefix, kt: kt})
		if len(batch) == tenantBatch {
			// Clone before LookupRange returns and closes/reuses its cursor buffer.
			next = opt.Some(keyAfter(key))
			return errPageStop
		}
		return nil
	})
	if err != nil && !errors.Is(err, errPageStop) {
		return nil, opt.None[[]byte](), err
	}
	return batch, next, nil
}

func (e TenantEnumerator) forEachMerged(written []tenantEntry, visit func(te tenantEntry) (bool, error)) error {
	lower := opt.Some(e.counters.Start)
	batch := make([]tenantEntry, 0, tenantBatch)
	bi, wi := 0, 0
	for {
		if bi == len(batch) {
			if l, ok := lower.Get(); ok {
				var err error
				if batch, lower, err = e.nextCounterBatch(l, batch); err != nil {
					return err
				}
				bi = 0
			}
		}
		hasB, hasW := bi < len(batch), wi < len(written)
		if !hasB && !hasW {
			return nil
		}
		var te tenantEntry
		switch {
		case !hasW:
			te = batch[bi]
			bi++
		case !hasB:
			te = written[wi]
			wi++
		default:
			switch bytes.Compare(batch[bi].prefix, written[wi].prefix) {
			case -1:
				te = batch[bi]
				bi++
			case 1:
				te = written[wi]
				wi++
			default:
				te = batch[bi]
				bi++
				wi++
			}
		}
		more, err := visit(te)
		if err != nil || !more {
			return err
		}
	}
}

func (e TenantEnumerator) forEachFromRows(visit func(te tenantEntry, rows keyspace.Span) (bool, error)) error {
	lower := e.all.Start
	for bytes.Compare(lower, e.all.End) < 0 {
		var found opt.Val[keyspace.Tenant]
		err := e.tx.LookupRange(lower, e.all.End, func(key, _ []byte) error {
			_, kt, _, err := tablekey.DecodeTableRowPrefix(key, e.typeID)
			if err != nil {
				return err
			}
			found = opt.Some(kt)
			return errPageStop
		})
		if err != nil && !errors.Is(err, errPageStop) {
			return err
		}
		kt, ok := found.Get()
		if !ok {
			return nil
		}
		prefix, err := tablekey.TableRowPrefix(e.t.Def.ID, kt)
		if err != nil {
			return err
		}
		rows, err := tablekey.TableRowSpan(e.t.Def.ID, kt.Scope())
		if err != nil {
			return err
		}
		more, err := visit(tenantEntry{prefix: prefix, kt: kt}, rows)
		if err != nil || !more {
			return err
		}
		lower = rows.End
	}
	return nil
}
