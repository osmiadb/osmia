package ddl

import (
	"context"
	"errors"
	"sort"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

var (
	int64Type  = types.Of(types.Int64)
	stringType = types.Of(types.String)
	nullString = typestest.Nullable(types.Of(types.String))
	nullInt64  = typestest.Nullable(types.Of(types.Int64))
)

// memTxn is a Txn over a map of keys. Its writes go to the map at once. A
// put of PutOnCommit writes its placeholder, and commit materializes its
// template.
type memTxn struct {
	keys   map[string][]byte
	fills  map[string]commitrequest.ValueTemplate
	nextID catalog.ObjectID
}

func (m *memTxn) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) { return m.get(key) }

func (m *memTxn) Scan(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return m.scan(lower, upper, fn)
}

// get returns the value at key.
func (m *memTxn) get(key []byte) ([]byte, bool, error) {
	v, ok := m.keys[string(key)]
	return v, ok, nil
}

// scan calls fn with each key from lower up to upper and its value.
func (m *memTxn) scan(lower, upper []byte, fn func(key, value []byte) error) error {
	var in []string
	for k := range m.keys {
		if k >= string(lower) && (upper == nil || k < string(upper)) {
			in = append(in, k)
		}
	}
	sort.Strings(in)
	for _, k := range in {
		if err := fn([]byte(k), m.keys[k]); err != nil {
			return err
		}
	}
	return nil
}

func (m *memTxn) Put(key, value []byte) error {
	m.keys[string(key)] = value
	delete(m.fills, string(key))
	return nil
}

func (m *memTxn) Delete(key []byte) error {
	delete(m.keys, string(key))
	delete(m.fills, string(key))
	return nil
}

func (m *memTxn) PutOnCommit(key []byte, tmpl commitrequest.ValueTemplate) error {
	if !tmpl.Valid() || tmpl.PlaceholderLen() != tmpl.MaxEncodedLen() {
		return errors.New("invalid or variable-length value template")
	}
	m.keys[string(key)] = tmpl.Placeholder()
	if m.fills == nil {
		m.fills = map[string]commitrequest.ValueTemplate{}
	}
	m.fills[string(key)] = tmpl
	return nil
}

// commit materializes each put of PutOnCommit at commit time at, as the
// commit of a transaction does. It fails the test when a value does not have
// the length of its placeholder.
func (m *memTxn) commit(t *testing.T, at time.Time) {
	t.Helper()
	for k, tmpl := range m.fills {
		v, err := tmpl.Materialize(ids.EpochMicrosOf(at), commitrequest.CommitPos{})
		if err != nil {
			t.Fatalf("the value of %q at the commit: %v", k, err)
		}
		if len(v) != len(m.keys[k]) {
			t.Fatalf("the value of %q at the commit has %d bytes, and its placeholder %d", k, len(v), len(m.keys[k]))
		}
		m.keys[k] = v
	}
	m.fills = nil
}
func (m *memTxn) DeleteRange([]byte, opt.Val[[]byte]) error { return nil }
func (m *memTxn) CatalogBytes() (int64, error)              { return catalog.Scan(m.scan).Bytes() }
func (m *memTxn) TenantTypes() (int, error)                 { return catalog.Scan(m.scan).TenantTypes() }
func (m *memTxn) NewObjectID() (catalog.ObjectID, error) {
	m.nextID++
	return m.nextID, nil
}
func (m *memTxn) Lookup(key []byte) ([]byte, bool, error) { return m.get(key) }

// wantReason fails the test when err is not the error want of the list.
func wantReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != want {
		t.Errorf("%s = %v, want the error %s", what, err, want.Reason())
	}
}

// statementAccount returns the account of a statement that never stops.
func statementAccount(*testing.T) *account.Statement {
	return account.NewRequest(context.Background(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
}
