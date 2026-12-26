package catalog

import (
	"errors"
	"math"
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestOnDeleteEmitHelpers(t *testing.T) {
	tbl := NewTable(10)
	idCol, _ := tbl.AddColumn("id", types.Of(types.Int64))
	_ = tbl.SetPrimaryKey("_pkey", []ColumnID{idCol})

	h1, err := AddOnDeleteEmit(tbl, OnDeleteEmit{Name: "a", Target: QueueTarget{ID: 20}, Stage: StagePublic})
	if err != nil || h1 != 1 {
		t.Fatalf("first AddOnDeleteEmit = (%d, %v), want (1, nil)", h1, err)
	}
	h2, err := AddOnDeleteEmit(tbl, OnDeleteEmit{Name: "b", Target: StreamTarget{ID: 21}, Stage: StagePublic})
	if err != nil || h2 != 2 {
		t.Fatalf("second AddOnDeleteEmit = (%d, %v), want (2, nil)", h2, err)
	}
	// Dropping hook 1 and adding hook 3 allocates MaxDeleteHookID+1 = 3.
	tbl.OnDeleteEmits = slices.Delete(tbl.OnDeleteEmits, 0, 1)
	h3, err := AddOnDeleteEmit(tbl, OnDeleteEmit{Name: "c", Target: QueueTarget{ID: 20}, Stage: StagePublic})
	if err != nil || h3 != 3 || tbl.MaxDeleteHookID != 3 {
		t.Fatalf("third AddOnDeleteEmit = (%d, %v, max=%d), want (3, nil, 3)", h3, err, tbl.MaxDeleteHookID)
	}
	// Dropping the newest hook (ID 3) and adding hook 4 must never reuse ID 3.
	tbl.OnDeleteEmits = slices.Delete(tbl.OnDeleteEmits, len(tbl.OnDeleteEmits)-1, len(tbl.OnDeleteEmits))
	h4, err := AddOnDeleteEmit(tbl, OnDeleteEmit{Name: "d", Target: QueueTarget{ID: 20}, Stage: StagePublic})
	if err != nil || h4 != 4 || tbl.MaxDeleteHookID != 4 {
		t.Fatalf("fourth AddOnDeleteEmit = (%d, %v, max=%d), want (4, nil, 4)", h4, err, tbl.MaxDeleteHookID)
	}
	if !HasOnDeleteEmit(tbl, "b") || HasOnDeleteEmit(tbl, "a") || HasOnDeleteEmit(tbl, "c") {
		t.Fatalf("HasOnDeleteEmit mismatch: %+v", tbl.OnDeleteEmits)
	}

	// MaxDeleteHookID persists through encode/decode even when all hooks are dropped.
	tbl.OnDeleteEmits = nil
	enc, err := EncodeDescriptor(tbl)
	if err != nil {
		t.Fatalf("EncodeDescriptor empty hooks: %v", err)
	}
	dec, err := DecodeDescriptor(tbl.ID, enc)
	if err != nil {
		t.Fatalf("DecodeDescriptor empty hooks: %v", err)
	}
	if got := dec.(*Table).MaxDeleteHookID; got != 4 {
		t.Fatalf("decoded MaxDeleteHookID = %d, want 4", got)
	}

	// Validation and decode reject hook ID 0 and hook ID > MaxDeleteHookID.
	for _, tc := range []struct {
		name string
		edit func(*Table)
	}{
		{"zero hook ID", func(x *Table) {
			x.OnDeleteEmits = []OnDeleteEmit{{ID: 0, Name: "z", Target: QueueTarget{ID: 20}, Stage: StagePublic}}
		}},
		{"hook ID above MaxDeleteHookID", func(x *Table) {
			x.MaxDeleteHookID = 1
			x.OnDeleteEmits = []OnDeleteEmit{{ID: 2, Name: "hi", Target: QueueTarget{ID: 20}, Stage: StagePublic}}
		}},
	} {
		bad := tbl.Clone()
		tc.edit(bad)
		if _, err := EncodeDescriptor(bad); err == nil {
			t.Fatalf("EncodeDescriptor accepted %s", tc.name)
		}
		msg, err := tableMessage(bad)
		if err != nil {
			t.Fatalf("tableMessage(%s): %v", tc.name, err)
		}
		raw, err := marshal(&internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: msg}})
		if err != nil {
			t.Fatalf("marshal(%s): %v", tc.name, err)
		}
		if _, err := DecodeDescriptor(bad.ID, raw); err == nil {
			t.Fatalf("DecodeDescriptor accepted %s", tc.name)
		}
	}

	// Overflow guard at MaxUint32.
	tbl.MaxDeleteHookID = math.MaxUint32
	tbl.OnDeleteEmits = []OnDeleteEmit{{ID: math.MaxUint32, Name: "max", Target: QueueTarget{ID: 20}, Stage: StagePublic}}
	if _, err := AddOnDeleteEmit(tbl, OnDeleteEmit{Name: "over", Target: QueueTarget{ID: 20}, Stage: StagePublic}); err == nil {
		t.Fatal("AddOnDeleteEmit unexpectedly succeeded past MaxUint32")
	}
}

func TestGiveDeleteHookName(t *testing.T) {
	taken := map[string]bool{}
	isTaken := func(n string) bool { return taken[n] }

	if got := GiveDeleteHookName("public", "public", "cleanup", isTaken); got != "_cleanup_emit" {
		t.Fatalf("same schema = %q, want _cleanup_emit", got)
	}
	taken["_cleanup_emit"] = true
	if got := GiveDeleteHookName("public", "public", "cleanup", isTaken); got != "_cleanup_emit1" {
		t.Fatalf("first collision = %q, want _cleanup_emit1", got)
	}
	taken["_cleanup_emit1"] = true
	taken["_cleanup_emit2"] = true
	if got := GiveDeleteHookName("public", "public", "cleanup", isTaken); got != "_cleanup_emit3" {
		t.Fatalf("third collision = %q, want _cleanup_emit3", got)
	}
	delete(taken, "_cleanup_emit1")
	if got := GiveDeleteHookName("public", "public", "cleanup", isTaken); got != "_cleanup_emit1" {
		t.Fatalf("freed gap = %q, want _cleanup_emit1", got)
	}
	if got := GiveDeleteHookName("app", "audit", "events", isTaken); got != "_audit_events_emit" {
		t.Fatalf("cross schema = %q, want _audit_events_emit", got)
	}
}

func TestIncomingDeleteHookHelpers(t *testing.T) {
	st := NewStream(50)
	h12 := IncomingDeleteHook{Table: 10, Hook: 2, Stage: StagePublic}
	h11 := IncomingDeleteHook{Table: 10, Hook: 1, Stage: StagePublic}
	h05 := IncomingDeleteHook{Table: 5, Hook: 1, Stage: StagePublic}

	d, added, err := AddIncomingDeleteHook(st, h12)
	if err != nil || !added {
		t.Fatalf("add h12 = (%v, %t, %v)", d, added, err)
	}
	d, added, err = AddIncomingDeleteHook(d, h12)
	if err != nil || added {
		t.Fatalf("duplicate add h12 = (%v, %t, %v), want changed=false", d, added, err)
	}
	d, added, err = AddIncomingDeleteHook(d, h11)
	if err != nil || !added {
		t.Fatalf("add h11 = (%v, %t, %v)", d, added, err)
	}
	d, added, err = AddIncomingDeleteHook(d, h05)
	if err != nil || !added {
		t.Fatalf("add h05 = (%v, %t, %v)", d, added, err)
	}
	got, ok := IncomingDeleteHooksOf(d)
	if !ok || !reflect.DeepEqual(got, []IncomingDeleteHook{h05, h11, h12}) {
		t.Fatalf("sorted hooks = %+v, want [%+v %+v %+v]", got, h05, h11, h12)
	}
	d, removed := RemoveIncomingDeleteHook(d, 10, 1)
	if !removed {
		t.Fatal("RemoveIncomingDeleteHook returned false for present hook")
	}
	if _, removed := RemoveIncomingDeleteHook(d, 10, 1); removed {
		t.Fatal("RemoveIncomingDeleteHook returned true for absent hook")
	}
	d, removed = RemoveIncomingDeleteHooksByTable(d, 10)
	if !removed {
		t.Fatal("RemoveIncomingDeleteHooksByTable returned false for present table")
	}
	got, _ = IncomingDeleteHooksOf(d)
	if !reflect.DeepEqual(got, []IncomingDeleteHook{h05}) {
		t.Fatalf("after remove by table = %+v, want [%+v]", got, h05)
	}
	// Original stream must remain untouched.
	if len(st.IncomingDeleteHooks) != 0 {
		t.Fatalf("AddIncomingDeleteHook mutated original descriptor: %+v", st.IncomingDeleteHooks)
	}
}

func TestCheckDefinitionEnforcesMaxOnDeleteEmits(t *testing.T) {
	tbl := NewTable(77)
	idCol, _ := tbl.AddColumn("id", types.Of(types.Int64))
	_ = tbl.SetPrimaryKey("_pkey", []ColumnID{idCol})
	for i := range MaxOnDeleteEmits + 1 {
		tbl.OnDeleteEmits = append(tbl.OnDeleteEmits, OnDeleteEmit{
			ID:     ids.DeleteHookID(i + 1),
			Name:   "h" + string(rune('a'+i%26)) + string(rune('a'+i/26)),
			Target: QueueTarget{ID: 99},
			Stage:  StagePublic,
		})
	}
	err := CheckDefinition(tbl, dberr.Ident{}, nil)
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.InvalidValue {
		t.Fatalf("CheckDefinition with %d hooks = %v, want INVALID_VALUE", len(tbl.OnDeleteEmits), err)
	}
}
