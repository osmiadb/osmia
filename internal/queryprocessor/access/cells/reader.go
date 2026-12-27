// Package cells decodes KV table rows through codec.Stored.ReadRow and
// codec.Stored.Row using a codec.Lookup backed by source.ScanSource and
// accounted in account.Statement.
package cells

import (
	"errors"

	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
)

// Reader implements codec.Lookup over a source.ScanSource, accounting fetched
// bytes in acct when acct is non-nil.
type Reader struct {
	src  source.ScanSource
	acct *account.Statement
}

// New returns a Reader backed by src and acct. src may be nil for inline-only
// decoding; Lookup fails if called without a ScanSource.
func New(src source.ScanSource, acct *account.Statement) Reader {
	return Reader{src: src, acct: acct}
}

// Lookup fetches key from src and accounts its bytes in acct.
func (r Reader) Lookup(key []byte) ([]byte, bool, error) {
	if r.src == nil {
		return nil, false, errors.New("cells: Lookup called without a ScanSource")
	}
	val, found, err := r.src.Lookup(key)
	if err != nil {
		return nil, false, err
	}
	if r.acct != nil {
		if err := r.acct.Pass(len(key) + len(val)); err != nil {
			return nil, false, err
		}
		if found {
			if n := rowvalue.CountedSize(key, val); n > 0 {
				r.acct.AddScanBytes(uint64(n))
			}
		}
	}
	return val, found, nil
}

// DecodeRead validates key and value via t.DecodeStored and finishes decoding
// for need as a plain codec.Row without retaining raw-field bytes.
func (r Reader) DecodeRead(t codec.Table, key, value []byte, need codec.Need) (codec.Row, error) {
	st, err := t.DecodeStored(key, value)
	if err != nil {
		return codec.Row{}, err
	}
	return st.ReadRow(r, need)
}

// Decode validates key and value via t.DecodeStored and finishes decoding for
// need as an owning codec.KVRow suitable for rowwrite.Change.Old and EncodeFrom.
func (r Reader) Decode(t codec.Table, key, value []byte, need codec.Need) (codec.KVRow, error) {
	st, err := t.DecodeStored(key, value)
	if err != nil {
		return codec.KVRow{}, err
	}
	return st.Row(r, need)
}
