package history_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/test/harness/history"
)

// oracleColumnarKinds independently classifies every table key kind so adding
// a new table key kind fails compilation here until IsColumnarKey is reviewed.
type oracleColumnarKinds struct{}

var _ tablekey.Kinds[bool] = oracleColumnarKinds{}

func (oracleColumnarKinds) TableRow() bool          { return false }
func (oracleColumnarKinds) IndexEntry() bool        { return false }
func (oracleColumnarKinds) UniqueEntry() bool       { return false }
func (oracleColumnarKinds) AutoIncrement() bool     { return false }
func (oracleColumnarKinds) ColumnarPart() bool      { return true }
func (oracleColumnarKinds) ColumnarWatermark() bool { return true }
func (oracleColumnarKinds) RowIdCounter() bool      { return false }
func (oracleColumnarKinds) RowIdMap() bool          { return false }
func (oracleColumnarKinds) ColumnarMark() bool      { return true }
func (oracleColumnarKinds) RowCell() bool           { return false }

func TestIsColumnarKeyMatchesOracleKinds(t *testing.T) {
	var columnarCount int
	for _, k := range keys.Kinds() {
		want, isTable := tablekey.MatchKind(k, oracleColumnarKinds{})
		want = isTable && want
		if want {
			columnarCount++
		}
		for _, sample := range [][]byte{k.Tag(), append(k.Tag(), 0x01, 0x02)} {
			if got := history.IsColumnarKey(sample); got != want {
				t.Errorf("history.IsColumnarKey(%x) for %s = %t, want %t", sample, k.Name(), got, want)
			}
		}
	}
	if columnarCount != 3 {
		t.Fatalf("classified %d columnar kinds, want 3", columnarCount)
	}
	for _, sample := range [][]byte{nil, {}, {0x00}, {0xff}} {
		if history.IsColumnarKey(sample) {
			t.Errorf("history.IsColumnarKey(%x) = true, want false", sample)
		}
	}
}
