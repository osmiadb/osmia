package kv_test

import (
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// TestStatsOfANewStateHaveTheBytesOfItsStep reads Stats while a step removes
// the files that its state replaced, so after the state became the current
// one and before the step returned. The numbers that show the state of a
// flush or of a merge of level 0 also have the bytes that it wrote.
func TestStatsOfANewStateHaveTheBytesOfItsStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s *kv.EngineStore
		var flushed, merged []uint64
		flush1 := slices.Index(kv.StepKindNames[:], "flush")
		merge := slices.Index(kv.StepKindNames[:], "level0_merge")
		fsys := &vfstest.HookFS{Base: vfs.NewMem(), OnRemove: func(base vfs.FS, name string) error {
			if s != nil {
				st, err := s.Stats()
				if err != nil {
					t.Errorf("Stats: %v", err)
				}
				if st.Level0Runs > 0 {
					flushed = append(flushed, st.StepBytes[flush1])
				}
				// Only the merge replaces data files here.
				if strings.HasSuffix(name, ".data") {
					merged = append(merged, st.StepBytes[merge])
				}
			}
			return base.Remove(name)
		}}
		store, ex, v := openOwned(t, fsys, ownerFixed(), func(err error) { t.Errorf("OnBroken: %v", err) })
		s = store
		writeKeys(t, s, 0, 100)
		flush(t, s)
		writeKeys(t, s, 50, 100)
		flush(t, s)
		backgroundtest.RunFor(t, ex, v, time.Minute)
		if len(flushed) == 0 || len(merged) == 0 {
			t.Fatalf("saw %d removes after a flush and %d removes of a merge, want some of each", len(flushed), len(merged))
		}
		if slices.Contains(flushed, 0) {
			t.Errorf("flush bytes beside the runs of level 0 = %v, want none 0", flushed)
		}
		if slices.Contains(merged, 0) {
			t.Errorf("level0_merge bytes beside the merged state = %v, want none 0", merged)
		}
	})
}
