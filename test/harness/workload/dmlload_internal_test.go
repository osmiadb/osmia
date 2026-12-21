package workload

import (
	"bytes"
	"encoding/json/jsontext"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"
)

func TestAddDMLBlindspotOpsAppendsSuffixOnly(t *testing.T) {
	seeds := []uint64{1, 2, 7, 20261201}
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			base, baseP := newBaseTxLoadWithPlanner(seed)
			full, fullP := NewTxLoadWithPlanner(seed)

			// Setup must create and seed UpseqTable before workers run.
			var sawCreate, sawSeed bool
			for _, op := range full.Setup {
				for _, step := range op.Steps() {
					if step.SQL == CreateUpseqTable {
						sawCreate = true
					}
					if strings.Contains(step.SQL, "INSERT INTO "+UpseqTable) {
						sawSeed = true
					}
				}
			}
			if !sawCreate || !sawSeed {
				t.Fatalf("Setup missing UpseqTable initialization: create=%t seed=%t", sawCreate, sawSeed)
			}

			// The base load ends at AddKeys, so no base worker may touch UpseqTable.
			for wi, w := range base.Workers {
				for oi, op := range w.Ops {
					if slices.ContainsFunc(op.Steps(), func(step history.Step) bool {
						return strings.Contains(step.SQL, UpseqTable)
					}) {
						t.Fatalf("base worker %d op %d unexpectedly touches %s before AddDMLBlindspotOps", wi, oi, UpseqTable)
					}
				}
			}

			// NewTxLoadWithPlanner runs AddDMLBlindspotOps after AddKeys so no
			// planned worker receives UpseqTable ops and no UpseqTable op receives
			// an AddKeys idempotency key.
			for wi, w := range full.Workers {
				isPlanned := slices.ContainsFunc(w.Ops, func(op TxOp) bool { return op.Planned })
				for oi, op := range w.Ops {
					touchesUpseq := slices.ContainsFunc(op.Steps(), func(step history.Step) bool {
						return strings.Contains(step.SQL, UpseqTable)
					})
					if !touchesUpseq {
						continue
					}
					if isPlanned {
						t.Fatalf("planned worker %d op %d unexpectedly touches %s", wi, oi, UpseqTable)
					}
					if ex, ok := op.ExecuteTx(); ok && ex.Idempotency.IsSome() {
						t.Fatalf("worker %d op %d on %s unexpectedly received ExecuteTx idempotency key", wi, oi, UpseqTable)
					}
					if tx, ok := op.Transaction(); ok && tx.Idempotency.IsSome() {
						t.Fatalf("worker %d op %d on %s unexpectedly received Transaction idempotency key", wi, oi, UpseqTable)
					}
				}
			}

			if len(full.Workers) != len(base.Workers) {
				t.Fatalf("worker count changed: base=%d full=%d", len(base.Workers), len(full.Workers))
			}

			baseMarkers := baseP.Markers
			appendedTotal := 0
			for wi, w := range full.Workers {
				prev := base.Workers[wi].Ops
				isPlanned := slices.ContainsFunc(prev, func(op TxOp) bool { return op.Planned })
				if len(w.Ops) < len(prev) {
					t.Fatalf("worker %d shrank from %d to %d ops", wi, len(prev), len(w.Ops))
				}
				if !txOpsEqual(w.Ops[:len(prev)], prev) {
					t.Fatalf("worker %d prefix differs between base load and NewTxLoadWithPlanner", wi)
				}
				if isPlanned && len(w.Ops) != len(prev) {
					t.Fatalf("planned worker %d had %d ops appended", wi, len(w.Ops)-len(prev))
				}
				for oi, op := range w.Ops[len(prev):] {
					appendedTotal++
					if m, marked := OpMarker(op); marked && m <= baseMarkers {
						t.Fatalf("worker %d appended op %d has marker %d <= prior max %d", wi, oi, m, baseMarkers)
					}
				}
			}
			if appendedTotal != 27 {
				t.Fatalf("appended %d ops, want 27", appendedTotal)
			}
			if fullP.Markers <= baseMarkers {
				t.Fatalf("planner markers did not advance: base=%d full=%d", baseMarkers, fullP.Markers)
			}

			AddDMLBlindspotOps(seedRand(seed, StreamDMLBlindspots), baseP, &base)
			if baseP.Markers != fullP.Markers {
				t.Fatalf("direct AddDMLBlindspotOps marker count %d != full %d", baseP.Markers, fullP.Markers)
			}
			for wi := range full.Workers {
				if !txOpsEqual(base.Workers[wi].Ops, full.Workers[wi].Ops) {
					t.Fatalf("worker %d differs between direct AddDMLBlindspotOps and NewTxLoadWithPlanner", wi)
				}
			}
		})
	}

	t.Run("all_planned_workers_untouched", func(t *testing.T) {
		base, p := newBaseTxLoadWithPlanner(7)
		plannedOp := base.Workers[0].Ops[0]
		plannedOp.Planned = true
		onlyPlanned := TxLoad{
			Tables:       base.Tables,
			TenantTables: base.TenantTables,
			Tenants:      base.Tenants,
			Workers:      []TxWorker{{Entry: history.EntryGRPC, Ops: []TxOp{plannedOp}}},
		}
		before := slices.Clone(onlyPlanned.Workers[0].Ops)
		beforeMarkers := p.Markers
		AddDMLBlindspotOps(seedRand(7, StreamDMLBlindspots), p, &onlyPlanned)
		if !txOpsEqual(onlyPlanned.Workers[0].Ops, before) {
			t.Fatalf("AddDMLBlindspotOps mutated all-planned worker")
		}
		if p.Markers != beforeMarkers {
			t.Fatalf("AddDMLBlindspotOps advanced markers from %d to %d with no unplanned workers", beforeMarkers, p.Markers)
		}
	})
}

func txOpsEqual(a, b []TxOp) bool {
	return equalValue(reflect.ValueOf(a), reflect.ValueOf(b))
}

func equalValue(a, b reflect.Value) bool {
	if !a.IsValid() || !b.IsValid() {
		return a.IsValid() == b.IsValid()
	}
	if a.Type() != b.Type() {
		return false
	}
	switch a.Kind() {
	case reflect.Func:
		return a.IsNil() == b.IsNil() && a.Pointer() == b.Pointer()
	case reflect.Interface, reflect.Pointer:
		if a.IsNil() || b.IsNil() {
			return a.IsNil() == b.IsNil()
		}
		return equalValue(a.Elem(), b.Elem())
	case reflect.Slice:
		if a.IsNil() != b.IsNil() || a.Len() != b.Len() {
			return false
		}
		for i := range a.Len() {
			if !equalValue(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	case reflect.Array:
		for i := range a.Len() {
			if !equalValue(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	case reflect.Struct:
		isHistVal := a.Type() == reflect.TypeFor[history.Value]()
		typ := a.Type()
		for i := range a.NumField() {
			if isHistVal && typ.Field(i).Name == "JSON" && !a.Field(i).IsNil() && !b.Field(i).IsNil() {
				if !jsonEqual(a.Field(i).Elem().String(), b.Field(i).Elem().String()) {
					return false
				}
				continue
			}
			if !equalValue(a.Field(i), b.Field(i)) {
				return false
			}
		}
		return true
	case reflect.Map:
		if a.IsNil() != b.IsNil() || a.Len() != b.Len() {
			return false
		}
		iter := a.MapRange()
		for iter.Next() {
			bv := b.MapIndex(iter.Key())
			if !bv.IsValid() || !equalValue(iter.Value(), bv) {
				return false
			}
		}
		return true
	case reflect.Bool:
		return a.Bool() == b.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return a.Int() == b.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return a.Uint() == b.Uint()
	case reflect.Float32, reflect.Float64:
		return a.Float() == b.Float()
	case reflect.Complex64, reflect.Complex128:
		return a.Complex() == b.Complex()
	case reflect.String:
		return a.String() == b.String()
	case reflect.Invalid:
		return false
	case reflect.Chan, reflect.UnsafePointer:
		return a.Equal(b)
	}
	return false
}

func jsonEqual(a, b string) bool {
	if a == b {
		return true
	}
	va := jsontext.Value(a)
	vb := jsontext.Value(b)
	if err := va.Canonicalize(jsontext.CanonicalizeRawInts(false), jsontext.CanonicalizeRawFloats(false)); err != nil {
		return false
	}
	if err := vb.Canonicalize(jsontext.CanonicalizeRawInts(false), jsontext.CanonicalizeRawFloats(false)); err != nil {
		return false
	}
	return bytes.Equal(va, vb)
}
