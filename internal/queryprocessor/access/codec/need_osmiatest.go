//go:build osmiatest

package codec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func omittedFieldValue(c catalog.Column, null bool, payload []byte) (types.Value, error) {
	if null {
		return types.HoleValue(types.ValueSlotBytes), nil
	}
	size, err := payloadMemorySize(c.Type, c.MaxFieldID, payload)
	if err != nil {
		return types.Value{}, err
	}
	return types.HoleValue(size), nil
}

func omittedOriginValue(v types.Value) types.Value {
	return types.HoleValue(types.ValueMemorySize(v))
}
