//go:build osmiatest

package statemachine

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// TestCatRingRecordedAtStageAfterCatalogRecord verifies directly on the ring
// that an entry's catalog point mutations or reset are already recorded when
// StageAfterCatalogRecord fires, strictly before tables.Write completes.
func TestCatRingRecordedAtStageAfterCatalogRecord(t *testing.T) {
	base := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	seed := keyspace.DescriptorKey(1)
	putKey := keyspace.DescriptorKey(2)

	overflowMuts := make([]logentry.Mutation, catalogChangeCap+1)
	for i := range overflowMuts {
		overflowMuts[i] = logentry.TablePut{Key: keyspace.DescriptorKey(ids.ObjectID(10 + i)), Value: []byte("o")}
	}

	cases := []struct {
		name      string
		mutations []logentry.Mutation
		wantKeys  [][]byte
		wantReset bool
	}{
		{
			name:      "point_put",
			mutations: []logentry.Mutation{logentry.TablePut{Key: putKey, Value: []byte("2")}},
			wantKeys:  [][]byte{putKey},
		},
		{
			name:      "point_delete",
			mutations: []logentry.Mutation{logentry.TableDelete{Key: seed}},
			wantKeys:  [][]byte{seed},
		},
		{
			name:      "range_delete",
			mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: keys.Descriptor.Tag(), Upper: keys.Descriptor.End()}},
			wantReset: true,
		},
		{
			name:      "single_entry_overflow",
			mutations: overflowMuts,
			wantReset: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := openInternalMachine(t)
			applyInternal(t, m, base, logentry.TablePut{Key: seed, Value: []byte("1")})

			var (
				sawHook bool
				hookErr error
			)
			SetCommitHook(func(stage CommitStage) {
				if stage != StageAfterCatalogRecord {
					return
				}
				sawHook = true
				if got := m.AppliedLSN(); got != 1 {
					hookErr = fmt.Errorf("AppliedLSN at StageAfterCatalogRecord = %d, want 1", got)
					return
				}
				m.views.mu.Lock()
				defer m.views.mu.Unlock()
				r := &m.views.cat
				if tc.wantReset {
					if r.floor != 2 || r.count != 0 || r.head != 0 || r.buf != nil {
						hookErr = fmt.Errorf("ring at StageAfterCatalogRecord = (floor=%d count=%d head=%d bufNil=%t), want (2, 0, 0, true)", r.floor, r.count, r.head, r.buf == nil)
						return
					}
					if got, _, ok := r.changesSince(1, 2); ok || got != nil {
						hookErr = fmt.Errorf("changesSince(1, 2) at StageAfterCatalogRecord = (%x, %t), want (nil, false)", got, ok)
					}
					return
				}
				if r.floor != 0 || r.count != 2 {
					hookErr = fmt.Errorf("ring at StageAfterCatalogRecord = (floor=%d count=%d), want (0, 2)", r.floor, r.count)
					return
				}
				got1, _, ok1 := r.changesSince(1, 2)
				if !ok1 || !slices.EqualFunc(got1, tc.wantKeys, bytes.Equal) {
					hookErr = fmt.Errorf("changesSince(1, 2) at StageAfterCatalogRecord = (%x, %t), want (%x, true)", got1, ok1, tc.wantKeys)
					return
				}
				wantAll := slices.Concat([][]byte{seed}, tc.wantKeys)
				got0, _, ok0 := r.changesSince(0, 2)
				if !ok0 || !slices.EqualFunc(got0, wantAll, bytes.Equal) {
					hookErr = fmt.Errorf("changesSince(0, 2) at StageAfterCatalogRecord = (%x, %t), want (%x, true)", got0, ok0, wantAll)
				}
			})
			defer SetCommitHook(nil)

			applyInternal(t, m, base.Add(time.Microsecond), tc.mutations...)
			if hookErr != nil {
				t.Fatal(hookErr)
			}
			if !sawHook {
				t.Fatal("StageAfterCatalogRecord hook did not run")
			}
		})
	}
}
