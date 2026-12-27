package access

import (
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/cells"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
)

// DecodeKVRow decodes a table_row entry that the caller already read, for the
// columns that need requests, as a row that an UPDATE or a DELETE can change.
// It reads external cells through tx and counts them in acct.
func DecodeKVRow(tx source.ScanSource, acct *account.Statement, t codec.Table, key, value []byte, need codec.Need) (codec.KVRow, error) {
	return cells.New(tx, acct).Decode(t, key, value, need)
}

// CellLookup returns a codec.Lookup that fetches external row_cell entries
// through tx and accounts their physical work in acct.
func CellLookup(tx source.ScanSource, acct *account.Statement) codec.Lookup {
	return cells.New(tx, acct)
}

func chargeRowRead(acct *account.Statement, scannedBytes *int64, key, value []byte) error {
	if scannedBytes != nil {
		*scannedBytes += rowvalue.CountedSize(key, value)
	}
	return acct.Pass(len(key) + len(value))
}
