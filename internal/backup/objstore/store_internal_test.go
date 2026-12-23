package objstore

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
)

func TestValidateSinglePutSize(t *testing.T) {
	key := backupfmt.MarkerKey()
	if err := validateSinglePutSize(OpPut, key, MaxSinglePutBytes); err != nil {
		t.Fatalf("validateSinglePutSize(MaxSinglePutBytes) = %v, want nil", err)
	}
	err := validateSinglePutSize(OpPutExclusive, key, MaxSinglePutBytes+1)
	se, ok := errors.AsType[*StoreError](err)
	if !ok || se.Op != OpPutExclusive {
		t.Fatalf("validateSinglePutSize(MaxSinglePutBytes+1) = %v (%T), want *StoreError with OpPutExclusive", err, err)
	}
}
