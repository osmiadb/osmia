//go:build osmiatest

package statemachine_test

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func TestCatalogChangesStageWindows(t *testing.T) {
	seed := keyspace.DescriptorKey(1)
	putKey := keyspace.DescriptorKey(2)

	type windowCase struct {
		name      string
		mutations []logentry.Mutation
		wantKeys  [][]byte
		resets    bool
	}
	cases := []windowCase{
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
	}
	for _, k := range allCatalogKinds(t) {
		cases = append(cases, windowCase{
			name:      "range_delete/" + k.Name(),
			mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: k.Tag(), Upper: k.End()}},
			resets:    true,
		})
	}
	overflowMuts := make([]logentry.Mutation, testCatalogChangeCap+1)
	for i := range overflowMuts {
		overflowMuts[i] = logentry.TablePut{Key: keyspace.DescriptorKey(ids.ObjectID(10 + i)), Value: []byte("o")}
	}
	cases = append(cases, windowCase{
		name:      "single_entry_overflow",
		mutations: overflowMuts,
		resets:    true,
	})

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := newMachine(t)
			applyAll(t, m, entry{t0, []logentry.Mutation{logentry.TablePut{Key: seed, Value: []byte("1")}}})
			vBefore := view(t, m)
			defer closeView(t, vBefore)

			checkLSN1 := func(label string, v *statemachine.View) error {
				if v.LSN() != 1 {
					return fmt.Errorf("%s: LSN = %d, want 1", label, v.LSN())
				}
				if got, ok := v.CatalogChangesSince(1); !ok || got != nil {
					return fmt.Errorf("%s: CatalogChangesSince(1) = (%x, %t), want (nil, true)", label, got, ok)
				}
				got0, ok0 := v.CatalogChangesSince(0)
				if tc.resets {
					if ok0 {
						return fmt.Errorf("%s: CatalogChangesSince(0) = (%x, true), want ok=false after reset", label, got0)
					}
					return nil
				}
				if !ok0 || !equalKeySlices(got0, [][]byte{seed}) {
					return fmt.Errorf("%s: CatalogChangesSince(0) = (%x, %t), want ([%x], true)", label, got0, ok0, seed)
				}
				return nil
			}
			checkLSN2 := func(label string, v *statemachine.View, fromWin logentry.LSN) error {
				if v.LSN() != 2 {
					return fmt.Errorf("%s: LSN = %d, want 2", label, v.LSN())
				}
				gotFromWin, okFromWin := v.CatalogChangesSince(fromWin)
				gotFrom0, okFrom0 := v.CatalogChangesSince(0)
				if tc.resets {
					if okFromWin || okFrom0 {
						return fmt.Errorf("%s: after reset: fromWin=(%x,%t) from0=(%x,%t), want both false", label, gotFromWin, okFromWin, gotFrom0, okFrom0)
					}
					return nil
				}
				if !okFromWin || !equalKeySlices(gotFromWin, tc.wantKeys) {
					return fmt.Errorf("%s: CatalogChangesSince(%d) = (%x, %t), want (%x, true)", label, fromWin, gotFromWin, okFromWin, tc.wantKeys)
				}
				wantAll := slices.Concat([][]byte{seed}, tc.wantKeys)
				if !okFrom0 || !equalKeySlices(gotFrom0, wantAll) {
					return fmt.Errorf("%s: CatalogChangesSince(0) = (%x, %t), want (%x, true)", label, gotFrom0, okFrom0, wantAll)
				}
				return nil
			}

			var (
				stages    []statemachine.CommitStage
				vInRecord *statemachine.View
				vInWrite  *statemachine.View
				hookErr   error
			)
			statemachine.SetCommitHook(func(stage statemachine.CommitStage) {
				stages = append(stages, stage)
				if hookErr != nil {
					return
				}
				switch stage {
				case statemachine.StageAfterCatalogRecord:
					v, err := m.Views().View()
					if err != nil {
						hookErr = fmt.Errorf("View at StageAfterCatalogRecord: %w", err)
						return
					}
					vInRecord = v
					if err := checkLSN1("StageAfterCatalogRecord hook", v); err != nil {
						hookErr = err
					}
				case statemachine.StageAfterTablesWrite:
					v, err := m.Views().View()
					if err != nil {
						hookErr = fmt.Errorf("View at StageAfterTablesWrite: %w", err)
						return
					}
					vInWrite = v
					if vInRecord == nil {
						hookErr = errors.New("StageAfterTablesWrite ran before StageAfterCatalogRecord")
						return
					}
					if err := checkLSN2("StageAfterTablesWrite hook", v, vInRecord.LSN()); err != nil {
						hookErr = err
					}
				case statemachine.StageAfterStreamMutate, statemachine.StageBeforeStreamReclaim, statemachine.StageInstallDrain, statemachine.StageSnapshotHeld, statemachine.StageBrokenReport, statemachine.StageBeforeStoreWrite:
				}
			})
			defer statemachine.SetCommitHook(nil)

			applyAll(t, m, entry{t0.Add(time.Microsecond), tc.mutations})
			if vInRecord != nil {
				defer closeView(t, vInRecord)
			}
			if vInWrite != nil {
				defer closeView(t, vInWrite)
			}
			if hookErr != nil {
				t.Fatal(hookErr)
			}
			if vInRecord == nil || vInWrite == nil {
				t.Fatalf("missing stage views: record=%v write=%v stages=%v", vInRecord, vInWrite, stages)
			}

			wantStages := []statemachine.CommitStage{statemachine.StageAfterCatalogRecord, statemachine.StageAfterTablesWrite}
			if !slices.Equal(stages, wantStages) {
				t.Fatalf("stages = %v, want %v", stages, wantStages)
			}

			// In StageAfterCatalogRecord, tables.Write has not happened yet, so
			// both vBefore and vInRecord still see LSN 1.
			for _, lv := range []*statemachine.View{vBefore, vInRecord} {
				if err := checkLSN1("post-Apply LSN 1 view", lv); err != nil {
					t.Fatal(err)
				}
			}

			// In StageAfterTablesWrite and after Apply, vInWrite and vAfter see
			// LSN 2. A caller comparing against vInRecord.LSN() (1) must never
			// be falsely told the catalog is unchanged.
			vAfter := view(t, m)
			defer closeView(t, vAfter)
			for _, hv := range []*statemachine.View{vInWrite, vAfter} {
				if err := checkLSN2("post-Apply LSN 2 view", hv, vInRecord.LSN()); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestCatalogChangesRandomizedInterleaving(t *testing.T) {
	defer statemachine.SetCommitHook(nil)
	catKinds := allCatalogKinds(t)
	ex := backgroundtest.New(t, clock.Real{})
	var (
		totalRecordChecks int
		totalWriteChecks  int
		totalFallbacks    int
		totalOverflows    int
		totalRangeResets  int
		totalEvictions    int
	)

	syncProjection := func(t *testing.T, v *statemachine.View, proj map[string]string, from logentry.LSN) (map[string]string, logentry.LSN, bool) {
		t.Helper()
		delta, ok := v.CatalogChangesSince(from)
		if !ok {
			return catalogIn(t, v), v.LSN(), false
		}
		for _, k := range delta {
			val, found, err := v.Get(k)
			if err != nil {
				t.Fatalf("View.Get(%x) at LSN %d: %v", k, v.LSN(), err)
			}
			if found {
				proj[string(k)] = string(val)
			} else {
				delete(proj, string(k))
			}
		}
		return proj, v.LSN(), true
	}

	for seed := 1; seed <= 200; seed++ {
		rng := rand.New(rand.NewPCG(uint64(seed), 0x56a2626))
		m, err := statemachine.Open(vfs.NewMem(), "state", statemachine.Options{
			Tables: kv.Options{Clock: clock.Real{}, Executor: ex},
		})
		if err != nil {
			t.Fatalf("seed %d Open: %v", seed, err)
		}

		model := map[string]string{}
		modelAt := []map[string]string{maps.Clone(model)}
		proj := map[string]string{}
		var projLSN logentry.LSN
		hookProj := map[string]string{}
		var hookLSN logentry.LSN
		var hookErr error
		var pendingLSN logentry.LSN
		var seedReset bool

		checkView := func(label string, v *statemachine.View, wantLSN logentry.LSN, cur map[string]string, curLSN logentry.LSN) (map[string]string, logentry.LSN, bool) {
			if v.LSN() != wantLSN {
				hookErr = fmt.Errorf("seed %d %s: view LSN = %d, want %d", seed, label, v.LSN(), wantLSN)
				return cur, curLSN, false
			}
			if got, ok := v.CatalogChangesSince(v.LSN()); !ok || got != nil {
				hookErr = fmt.Errorf("seed %d %s: CatalogChangesSince(at=%d) = (%x, %t), want (nil, true)", seed, label, v.LSN(), got, ok)
				return cur, curLSN, false
			}
			nextProj, nextLSN, hit := syncProjection(t, v, cur, curLSN)
			if !maps.Equal(nextProj, modelAt[v.LSN()]) {
				hookErr = fmt.Errorf("seed %d %s: LSN %d projection mismatch (hit=%t)", seed, label, v.LSN(), hit)
				return nextProj, nextLSN, hit
			}
			// Also cross-check a random earlier LSN against the full history model.
			oldLSN := logentry.LSN(rng.IntN(int(v.LSN()) + 1))
			if delta, ok := v.CatalogChangesSince(oldLSN); ok {
				rebuilt := maps.Clone(modelAt[oldLSN])
				for _, k := range delta {
					val, found, err := v.Get(k)
					if err != nil {
						hookErr = fmt.Errorf("seed %d %s: Get(%x) at LSN %d: %w", seed, label, k, v.LSN(), err)
						return nextProj, nextLSN, hit
					}
					if found {
						rebuilt[string(k)] = string(val)
					} else {
						delete(rebuilt, string(k))
					}
				}
				if !maps.Equal(rebuilt, modelAt[v.LSN()]) {
					hookErr = fmt.Errorf("seed %d %s: delta(%d..%d) diverged from model", seed, label, oldLSN, v.LSN())
				}
			} else {
				totalFallbacks++
				if !seedReset {
					totalEvictions++
				}
			}
			return nextProj, nextLSN, hit
		}

		statemachine.SetCommitHook(func(stage statemachine.CommitStage) {
			if hookErr != nil {
				return
			}
			switch stage {
			case statemachine.StageAfterCatalogRecord:
				v, err := m.Views().View()
				if err != nil {
					hookErr = err
					return
				}
				totalRecordChecks++
				var hit bool
				hookProj, hookLSN, hit = checkView("StageAfterCatalogRecord", v, pendingLSN-1, hookProj, hookLSN)
				if !hit {
					totalFallbacks++
				}
				hookErr = errors.Join(hookErr, v.Close())
			case statemachine.StageAfterTablesWrite:
				v, err := m.Views().View()
				if err != nil {
					hookErr = err
					return
				}
				totalWriteChecks++
				var hit bool
				hookProj, hookLSN, hit = checkView("StageAfterTablesWrite", v, pendingLSN, hookProj, hookLSN)
				if !hit {
					totalFallbacks++
				}
				hookErr = errors.Join(hookErr, v.Close())
			case statemachine.StageAfterStreamMutate, statemachine.StageBeforeStreamReclaim, statemachine.StageInstallDrain, statemachine.StageSnapshotHeld, statemachine.StageBrokenReport, statemachine.StageBeforeStoreWrite:
			}
		})

		const steps = 32
		overflowDone := false
		for step := 1; step <= steps; step++ {
			var muts []logentry.Mutation
			applyModel := func(m logentry.Mutation) {
				switch m := m.(type) {
				case logentry.TablePut:
					if logentry.ChangesCatalog(m) {
						model[string(m.Key)] = string(m.Value)
					}
				case logentry.TableDelete:
					if logentry.ChangesCatalog(m) {
						delete(model, string(m.Key))
					}
				case logentry.TableDeleteRange:
					if logentry.ChangesCatalog(m) {
						lo, hi := string(m.Lower), string(m.Upper)
						maps.DeleteFunc(model, func(k, _ string) bool {
							return k >= lo && k < hi
						})
					}
				case logentry.StreamAppend, logentry.StreamDelete:
				}
			}
			add := func(mut logentry.Mutation) {
				muts = append(muts, mut)
				applyModel(mut)
			}

			switch {
			case seed%50 == 0 && !overflowDone && step == steps/2:
				overflowDone = true
				seedReset = true
				totalOverflows++
				for i := range testCatalogChangeCap + 1 {
					k := keyspace.DescriptorKey(ids.ObjectID(1000 + i))
					add(logentry.TablePut{Key: k, Value: []byte(fmt.Sprintf("o%d", step))})
				}
			case seed%25 == 0 && step%8 == 0:
				// Burst writes across 4 steps exceed catalogChangeCap to force
				// wraparound and partial-entry eviction without overflowing a single entry.
				burst := 1050 + rng.IntN(250)
				for i := range burst {
					k := keyspace.DescriptorKey(ids.ObjectID(1 + rng.IntN(64)))
					add(logentry.TablePut{Key: k, Value: []byte(fmt.Sprintf("b%d-%d", step, i))})
				}
			default:
				switch rng.IntN(6) {
				case 0, 1:
					// Catalog point puts (1..4 keys, allowing duplicates in one entry).
					n := 1 + rng.IntN(4)
					for range n {
						k := catKinds[rng.IntN(len(catKinds))]
						key := catalogKeyFor(k, uint64(1+rng.IntN(6)))
						add(logentry.TablePut{Key: key, Value: []byte(fmt.Sprintf("s%d-%d", seed, step))})
					}
				case 2:
					// Catalog point deletes.
					k := catKinds[rng.IntN(len(catKinds))]
					key := catalogKeyFor(k, uint64(1+rng.IntN(6)))
					add(logentry.TableDelete{Key: key})
				case 3:
					// Reserve burst-only seeds (25, 75, 125, 175) without range
					// resets so pure ring eviction and partial-entry eviction
					// are always exercised in addition to range-reset seeds.
					if seed%25 == 0 && seed%50 != 0 {
						k := catKinds[rng.IntN(len(catKinds))]
						key := catalogKeyFor(k, uint64(1+rng.IntN(6)))
						add(logentry.TablePut{Key: key, Value: []byte(fmt.Sprintf("p%d-%d", seed, step))})
						break
					}
					// Catalog range delete.
					k := catKinds[rng.IntN(len(catKinds))]
					seedReset = true
					totalRangeResets++
					add(logentry.TableDeleteRange{Lower: k.Tag(), Upper: k.End()})
				case 4:
					// Data point puts/deletes.
					dataKey := fmt.Appendf(nil, "%sr%d", keys.TableRow.Tag(), rng.IntN(5))
					if rng.IntN(2) == 0 {
						add(logentry.TablePut{Key: dataKey, Value: []byte("d")})
					} else {
						add(logentry.TableDelete{Key: dataKey})
					}
				case 5:
					// Data range delete that must not touch the catalog ring.
					if rng.IntN(2) == 0 {
						add(logentry.TableDeleteRange{Lower: keys.TableRow.Tag(), Upper: keys.TableRow.End()})
					} else {
						add(logentry.TableDeleteRange{Lower: keys.ConsumerState.Tag(), Upper: keys.Role.Tag()})
					}
				}
			}

			modelAt = append(modelAt, maps.Clone(model))
			pendingLSN = logentry.LSN(step)
			applyAll(t, m, entry{t0.Add(time.Duration(step) * time.Microsecond), muts})
			if hookErr != nil {
				statemachine.SetCommitHook(nil)
				_ = m.Close()
				t.Fatal(hookErr)
			}

			if step == steps || rng.IntN(2) == 0 {
				v := view(t, m)
				proj, projLSN, _ = checkView("afterApply", v, logentry.LSN(step), proj, projLSN)
				closeView(t, v)
				if hookErr != nil {
					statemachine.SetCommitHook(nil)
					_ = m.Close()
					t.Fatal(hookErr)
				}
			}
		}
		statemachine.SetCommitHook(nil)
		if err := m.Close(); err != nil {
			t.Fatalf("seed %d Close: %v", seed, err)
		}
	}

	if totalRecordChecks == 0 || totalWriteChecks == 0 || totalFallbacks == 0 || totalOverflows == 0 || totalRangeResets == 0 || totalEvictions == 0 {
		t.Fatalf("incomplete coverage: record=%d write=%d fallbacks=%d overflows=%d rangeResets=%d evictions=%d", totalRecordChecks, totalWriteChecks, totalFallbacks, totalOverflows, totalRangeResets, totalEvictions)
	}
}
