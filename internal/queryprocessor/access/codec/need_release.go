//go:build !osmiatest

package codec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func omittedFieldValue(c catalog.Column, null bool, payload []byte) (types.Value, error) {
	return decodeField(c, null, payload)
}

func omittedOriginValue(v types.Value) types.Value {
	return v
}
