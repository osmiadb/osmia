package statemachine

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// A scan of a View whose Select fails, as a Select does when the request is
// canceled or the statement passes its time, returns that failure as it is,
// over the rows of a part: the part is not corrupted, so no break of a
// Store is reported, and the Machine applies and checkpoints the next entry.
func TestAFailureOfASelectLeavesTheMachineWhole(t *testing.T) {
	var broken error
	onBroken := func(err error) { broken = err }
	m, err := Open(vfs.NewMem(), "state", Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{}), OnBroken: onBroken}, Columnar: columnar.Options{OnBroken: onBroken}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	}()
	apply := func(lsn logentry.LSN, seq uint64) {
		t.Helper()
		data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: time.Date(2026, 12, 1, 9, 0, int(seq), 5, time.UTC), Mutations: []logentry.Mutation{columnarAppend(seq)}})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(lsn, data); err != nil {
			t.Fatalf("Apply at LSN %d: %v", lsn, err)
		}
		if err := m.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint after LSN %d: %v", lsn, err)
		}
	}
	apply(1, 1)
	v, err := m.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	r := ColumnarRead{Table: 7, TimeMin: math.MinInt64, TimeMax: math.MaxInt64, Filter: []uint32{1}, Select: func(ColumnarBatch) ([]int, error) { return nil, context.Canceled }}
	err = v.ScanColumnar(r, func(ColumnarBatch) error { return nil })
	if !errors.Is(err, context.Canceled) || errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Errorf("the scan whose Select failed = %v, want the failure of Select alone", err)
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	apply(2, 2)
	if broken != nil {
		t.Errorf("the failure of a Select reported a break: %v", broken)
	}
}
