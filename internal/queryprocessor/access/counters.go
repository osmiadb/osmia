package access

import (
	"fmt"
	"math"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The functions of this file build the counters of the AUTO_INCREMENT
// columns. A table has one counter for each AUTO_INCREMENT column, and a
// table with a tenant column has one for each tenant and column. The key of
// a counter has the tenant ID of the row, as the key of the row does. The
// value of a counter is the message AutoIncrementCounter: a number at least
// as high as each number that the counter gave. The transaction takes the
// numbers through the leader, and its commit writes the counter with a mark,
// so the functions here read no counter in a transaction.

// Counter returns the mark of the counter of the AUTO_INCREMENT column col of
// t for the row row, which a statement writes to t: the counter of the
// tenant of the row in a table with a tenant column, and the counter of the
// table otherwise. The commit of the transaction writes the counter with the
// mark, of the value commitrequest.Counter. Counter fails as Encode does
// when the value of the tenant column breaks the rule of tenant IDs, or is
// of another tenant than the transaction.
func Counter(t Table, col catalog.Column, row []types.Value) (commitrequest.Mark, error) {
	id, err := t.writtenTenant(row)
	if err != nil {
		return commitrequest.Mark{}, err
	}
	return counterOf(t, col, id)
}

// TenantCounter returns the mark of the counter of the AUTO_INCREMENT column
// col of t that a statement of the tenant of t raises: the counter of the
// tenant of t in a table with a tenant column, and the counter of the table
// otherwise.
func TenantCounter(t Table, col catalog.Column) (commitrequest.Mark, error) {
	id := t.Tenant
	if !t.Def.HasTenant() {
		id = tenant.Key{}
	}
	return counterOf(t, col, id)
}

// counterOf returns the mark of the counter of the AUTO_INCREMENT column col
// of t for the tenant ID id.
func counterOf(t Table, col catalog.Column, id tenant.Key) (commitrequest.Mark, error) {
	kt, err := keyTenant(t.Def, id)
	if err != nil {
		return commitrequest.Mark{}, err
	}
	key, err := keyspace.AutoIncrementKey(uint64(t.Def.ID), uint64(col.ID), kt)
	if err != nil {
		return commitrequest.Mark{}, fmt.Errorf("encode the key of the counter of the column %q of the table %d: %w", col.Name, t.Def.ID, err)
	}
	return commitrequest.Mark{Key: key, Prefix: counterPrefix, Value: commitrequest.Counter}, nil
}

// counterPrefix is the bytes of the value of a counter before the number,
// which follows them as an unsigned varint: the tag of the field of the
// number in the message AutoIncrementCounter. The Adjudicator writes the
// number when it knows it, without this package.
var counterPrefix = func() []byte {
	field := (&internalv1.AutoIncrementCounter{}).ProtoReflect().Descriptor().Fields().ByName("highest_number")
	return protowire.AppendTag(nil, field.Number(), protowire.VarintType)
}()

// CounterLimit returns the highest number of the counter of the
// AUTO_INCREMENT column col: the largest value of its type, INT64 or UINT64.
func CounterLimit(col catalog.Column) uint64 {
	if col.Type.ValueType().Kind() == types.Int64 {
		return math.MaxInt64
	}
	return math.MaxUint64
}

// Number returns the value of the AUTO_INCREMENT column col for the number n
// of its counter, which is at most CounterLimit of col.
func Number(col catalog.Column, n uint64) types.Value {
	if col.Type.ValueType().Kind() == types.Int64 {
		return types.Int64Value(int64(n))
	}
	return types.Uint64Value(n)
}

// Raises returns the number to which the value v, which a statement writes
// to the AUTO_INCREMENT column col, raises its counter, and false when v
// raises no counter: v is NULL, or below 1.
func Raises(col catalog.Column, v types.Value) (uint64, bool) {
	switch {
	case v.IsNull():
		return 0, false
	case col.Type.ValueType().Kind() == types.Int64:
		n := v.AsInt64()
		return uint64(n), n > 0
	}
	n := v.AsUint64()
	return n, n > 0
}

// Floor returns the number to which SET AUTO_INCREMENT on the
// AUTO_INCREMENT column col of the table t raises its counter for the value
// v of its expression, which has the type of col. It fails with
// INVALID_VALUE when v is NULL, and with VALUE_OUT_OF_RANGE when v is
// negative.
func Floor(t Table, col catalog.Column, v types.Value) (uint64, error) {
	switch {
	case v.IsNull():
		//msgcheck:allow the message holds the names of a column and a table, which the rule allows
		return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("SET AUTO_INCREMENT on the column %s of the table %s has the value NULL; write the number to which the counter goes", col.Name, t.Name))
	case col.Type.ValueType().Kind() == types.Int64:
		n := v.AsInt64()
		if n < 0 {
			//msgcheck:allow the message holds the names of a column and a table, which the rule allows
			return 0, dberr.New(reasons.ValueOutOfRange, fmt.Sprintf("SET AUTO_INCREMENT on the column %s of the table %s has a negative value; the counter takes a number from 0", col.Name, t.Name))
		}
		return uint64(n), nil
	}
	return v.AsUint64(), nil
}

// CounterFull returns the VALUE_OUT_OF_RANGE error of an INSERT into the
// table t that needs a number of the counter of the AUTO_INCREMENT column
// col after the counter gave its highest number.
func CounterFull(t Table, col catalog.Column) error {
	//msgcheck:allow the message holds the names of a column, a table, and a type, and the largest value of the type, which the rule allows
	return dberr.New(reasons.ValueOutOfRange, fmt.Sprintf("the counter of the AUTO_INCREMENT column %s of the table %s gave its highest number %d, the largest value of the type %s, and has no number for the row", col.Name, t.Name, CounterLimit(col), col.Type))
}

// DecodeCounter decodes the value of the key of a counter.
func DecodeCounter(value []byte) (uint64, error) {
	var msg internalv1.AutoIncrementCounter
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(value, &msg); err != nil {
		return 0, fmt.Errorf("decode the value of the key of a counter: %w", err)
	}
	return msg.GetHighestNumber(), nil
}

// DecodeRowIDCounter decodes the value of a row_id_counter key.
func DecodeRowIDCounter(value []byte) (uint64, error) {
	var msg internalv1.RowIdCounter
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(value, &msg); err != nil {
		return 0, fmt.Errorf("decode the value of a row_id_counter key: %w", err)
	}
	return msg.GetHighestRowId(), nil
}
