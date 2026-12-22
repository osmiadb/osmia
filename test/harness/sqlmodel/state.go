package sqlmodel

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Row is a row of a table: the text of its key (RowKey), and a value for
// each column of the definition of the table at its state, in the order of
// the columns.
type Row struct {
	Key    string
	Values []Value
}

// Tables gives the statements the tables of one state by their object IDs:
// the definition of each table at the state, and its rows. The model reads
// a state only through Tables, so a caller can build one from a layer of a
// State Machine, from a model of the commits, or from rows that a test
// writes (State).
type Tables interface {
	// Def returns the definition of the table id at the state.
	Def(id catalog.ObjectID) (*catalog.Table, bool)
	// Rows returns the rows of the table id that a statement of the tenant
	// tn sees, or every row for tn "", in the order of the texts of their
	// keys. A table without a tenant column gives every row to every
	// tenant.
	Rows(id catalog.ObjectID, tn string) ([]Row, error)
	// Row returns the row of the table id whose text of its key is key, of
	// any tenant.
	Row(id catalog.ObjectID, key string) ([]Value, bool, error)
}

// State is a state that holds its rows in memory: Tables over a Catalog.
type State struct {
	cat  *Catalog
	rows map[catalog.ObjectID]map[string][]Value
}

// NewState returns a state of the tables of c with no row.
func NewState(c *Catalog) *State {
	return &State{cat: c, rows: map[catalog.ObjectID]map[string][]Value{}}
}

// Catalog returns the catalog of s.
func (s *State) Catalog() *Catalog { return s.cat }

// Def returns the definition of the table id in the catalog of s.
func (s *State) Def(id catalog.ObjectID) (*catalog.Table, bool) {
	t, _, ok := s.cat.TableByID(id)
	return t, ok
}

// Put writes the row values of the table id, in place of the row with the
// same key.
func (s *State) Put(id catalog.ObjectID, values []Value) error {
	t, ok := s.Def(id)
	if !ok {
		return fmt.Errorf("the state has no table %d", id)
	}
	if len(values) != len(t.Columns) {
		return fmt.Errorf("a row of %d values of the table %d, which has %d columns", len(values), id, len(t.Columns))
	}
	key, err := RowKey(t, values)
	if err != nil {
		return err
	}
	if s.rows[id] == nil {
		s.rows[id] = map[string][]Value{}
	}
	s.rows[id][key] = slices.Clone(values)
	return nil
}

// Delete deletes the row of the table id whose key is key.
func (s *State) Delete(id catalog.ObjectID, key string) { delete(s.rows[id], key) }

// Rows returns the rows of the table id that the tenant tn sees.
func (s *State) Rows(id catalog.ObjectID, tn string) ([]Row, error) {
	t, ok := s.Def(id)
	if !ok {
		return nil, fmt.Errorf("the state has no table %d", id)
	}
	var out []Row
	for _, key := range slices.Sorted(maps.Keys(s.rows[id])) {
		row := s.rows[id][key]
		if tn == "" || s.cat.Layout().rowTenantIs(t, row, tn) {
			out = append(out, Row{Key: key, Values: row})
		}
	}
	return out, nil
}

// Row returns the row of the table id whose key is key.
func (s *State) Row(id catalog.ObjectID, key string) ([]Value, bool, error) {
	if _, ok := s.Def(id); !ok {
		return nil, false, fmt.Errorf("the state has no table %d", id)
	}
	row, ok := s.rows[id][key]
	return row, ok, nil
}

// Apply writes the changes of a run of statements to s (Tx.Changes).
func (s *State) Apply(changes []Change) error {
	for _, ch := range changes {
		if ch.Deleted {
			s.Delete(ch.Table, ch.Key)
			continue
		}
		t, ok := s.Def(ch.Table)
		if !ok {
			return fmt.Errorf("the state has no table %d", ch.Table)
		}
		if err := s.Put(ch.Table, ProjectRow(ch.Values, ch.Def, t)); err != nil {
			return err
		}
	}
	return nil
}

// RowKey returns the text of the key of the row row of t: the JSON of the
// value of its tenant column, when t has one, and of the values of its
// primary key, by the IDs of the columns. The model names a row by its
// table and this text, and not by the key that the server encodes, so a
// fault of the encoding of the keys gives other rows than the model expects.
func RowKey(t *catalog.Table, row []Value) (string, error) {
	var key []Value
	ids := t.PrimaryKey.Columns
	if t.HasTenant() {
		ids = append([]catalog.ColumnID{t.TenantColumn}, ids...)
	}
	for _, id := range ids {
		pos, ok := t.ColumnIndex(id)
		if !ok {
			return "", fmt.Errorf("the key of the table %d has the column ID %d, which the table does not have", t.ID, id)
		}
		if row[pos].IsNull() {
			return "", fmt.Errorf("the key of a row of the table %d has NULL in the column %s", t.ID, t.Columns[pos].Name)
		}
		key = append(key, row[pos])
	}
	b, err := json.Marshal(key, json.Deterministic(true))
	if err != nil {
		return "", fmt.Errorf("the key of a row of the table %d: %w", t.ID, err)
	}
	return string(b), nil
}

// RefKey returns the text of the key, as RowKey returns it, of the row of
// target that the values vs of a link name in the tenant tn.
func RefKey(target *catalog.Table, tn string, vs []Value) (string, error) {
	if len(target.PrimaryKey.Columns) != len(vs) {
		return "", fmt.Errorf("the target %d of a link has a primary key of %d columns, got %d", target.ID, len(target.PrimaryKey.Columns), len(vs))
	}
	key := make([]Value, 0, len(vs)+1)
	if target.HasTenant() {
		pos, ok := target.ColumnIndex(target.TenantColumn)
		if !ok {
			return "", fmt.Errorf("the tenant column of the table %d is no column of the table", target.ID)
		}
		tv, err := TenantValue(target.Columns[pos], tn)
		if err != nil {
			return "", err
		}
		key = append(key, tv)
	}
	key = append(key, vs...)
	text, err := json.Marshal(key, json.Deterministic(true))
	return string(text), err
}

// TenantValue returns the value of the tenant column c whose tenant is the
// tenant ref tn.
func TenantValue(c catalog.Column, tn string) (Value, error) {
	id, err := TenantKeyOf(tn)
	if err != nil {
		return Value{}, err
	}
	v, ok := id.Value(c.Type.ValueType().Kind())
	if !ok {
		return Value{}, fmt.Errorf("no value of the tenant column %s has the tenant ID of the batch", c.Name)
	}
	return ValueOf(v, c.Type)
}

// rowTenantIs reports whether the row row of t has the tenant ID tn under l,
// or whether t has no tenant column, so that its rows are of every tenant.
func (l TenantLayout) rowTenantIs(t *catalog.Table, row []Value, tn string) bool {
	id, ok := l.RowTenant(t, row)
	return !ok || id == tn
}

// RowTenant returns the tenant ref of the row row of t under l. ok is false
// when t has no tenant column. A value of the tenant column that is no tenant
// ID gives "".
func (l TenantLayout) RowTenant(t *catalog.Table, row []Value) (id string, ok bool) {
	if !t.HasTenant() {
		return "", false
	}
	pos, found := t.ColumnIndex(t.TenantColumn)
	if !found {
		return "", true
	}
	id, _ = l.TenantOf(uint64(t.TenantTypeID()), row[pos])
	return id, true
}

// RowTenant returns the tenant ref (TenantRef) of the row row of t. ok is
// false when t has no tenant column. A value of the tenant column that is no
// tenant ID gives "".
func RowTenant(t *catalog.Table, row []Value) (id string, ok bool) {
	return DefaultTenantLayout().RowTenant(t, row)
}

// ErrNoTable says that a statement names a table that its catalog does not
// have, and ErrNoColumn a column that its table does not have, or that the
// state that the statement runs on no longer has.
var (
	ErrNoTable  = errors.New("no table has the name")
	ErrNoColumn = errors.New("no column has the name")
)

// MissingName reports whether err says that a statement names a table or a
// column that its catalog does not have, or whose column the state that it
// runs on no longer has.
func MissingName(err error) bool { return errors.Is(err, ErrNoTable) || errors.Is(err, ErrNoColumn) }

// ProjectRow returns the row row of the definition from as the definition
// to of the same table gives it, by the IDs of the columns and of the
// fields of each Struct. A column of to that from does not have holds NULL,
// and a column of from that to does not have goes. A statement that names
// a column that the state no longer has fails before it reads a row
// (Bound.named).
func ProjectRow(row []Value, from, to *catalog.Table) []Value {
	if from == to {
		return row
	}
	out := make([]Value, len(to.Columns))
	for i, c := range to.Columns {
		j, ok := from.ColumnIndex(c.ID)
		if !ok {
			out[i] = history.NullValue()
			continue
		}
		out[i] = ProjectValue(row[j], from.Columns[j].Type, c.Type)
	}
	return out
}

// ProjectValue returns the value v of the type from as a value of the type
// to of the same column: the fields of each Struct by their IDs, with NULL
// for a field that from does not have.
func ProjectValue(v Value, from, to types.Type) Value {
	if v.IsNull() {
		return v
	}
	typ, ok := to.Kind().SQLType()
	if !ok {
		return v
	}
	// A value of a type without fields stays as it is.
	keep := func() Value { return v }
	return typ.Match(sqltypes.Cases[func() Value]{
		Bool:      keep,
		Int64:     keep,
		Uint64:    keep,
		Decimal:   keep,
		Float64:   keep,
		String:    keep,
		Bytes:     keep,
		Uuid:      keep,
		Timestamp: keep,
		Date:      keep,
		Interval:  keep,
		Json:      keep,
		Array: func() Value {
			if v.Array == nil || from.Kind() != types.Array {
				return v
			}
			var elems []Value
			for _, e := range *v.Array {
				elems = append(elems, ProjectValue(e, from.Elem(), to.Elem()))
			}
			return history.ArrayValue(elems...)
		},
		Struct: func() Value {
			if v.Struct == nil || from.Kind() != types.Struct {
				return v
			}
			old := from.Fields()
			var fields []Value
			for _, f := range to.Fields() {
				k := slices.IndexFunc(old, func(o types.Field) bool { return o.ID == f.ID })
				if k < 0 || k >= len(*v.Struct) {
					fields = append(fields, history.NullValue())
					continue
				}
				fields = append(fields, ProjectValue((*v.Struct)[k], old[k].Type, f.Type))
			}
			return history.StructValue(fields...)
		},
		Map: func() Value {
			if v.Map == nil || from.Kind() != types.Map {
				return v
			}
			var entries []MapEntry
			for _, e := range *v.Map {
				entries = append(entries, MapEntry{Key: e.Key, Value: ProjectValue(e.Value, from.Value(), to.Value())})
			}
			return history.MapValue(entries...)
		},
	})()
}

// sortRows sorts rows by the texts of their keys.
func sortRows(rows []Row) {
	slices.SortFunc(rows, func(a, b Row) int { return strings.Compare(a.Key, b.Key) })
}
