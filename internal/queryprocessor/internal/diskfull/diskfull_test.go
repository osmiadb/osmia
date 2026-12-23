package diskfull

import (
	"errors"
	"os"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func TestTxSummaryFenceAndUnfenceCoupling(t *testing.T) {
	cases := []struct {
		name    string
		classes []bind.DiskFullClass
		want    bool
	}{
		{"fence_alone", []bind.DiskFullClass{bind.DiskFullAdmitFence}, true},
		{"fence_purge", []bind.DiskFullClass{bind.DiskFullAdmitFence, bind.DiskFullAdmitPurge}, true},
		{"fence_purge_unfence", []bind.DiskFullClass{bind.DiskFullAdmitFence, bind.DiskFullAdmitPurge, bind.DiskFullAdmitUnfence}, true},
		{"fence_purge_purge_unfence", []bind.DiskFullClass{bind.DiskFullAdmitFence, bind.DiskFullAdmitPurge, bind.DiskFullAdmitPurge, bind.DiskFullAdmitUnfence}, true},
		{"fence_unfence_without_purge", []bind.DiskFullClass{bind.DiskFullAdmitFence, bind.DiskFullAdmitUnfence}, false},
		{"fence_select", []bind.DiskFullClass{bind.DiskFullAdmitFence, bind.DiskFullAdmitClient}, false},
		{"fence_purge_select", []bind.DiskFullClass{bind.DiskFullAdmitFence, bind.DiskFullAdmitPurge, bind.DiskFullAdmitClient}, false},
		{"fence_insert", []bind.DiskFullClass{bind.DiskFullAdmitFence, bind.DiskFullRejectClient}, false},
		{"purge_unfence", []bind.DiskFullClass{bind.DiskFullAdmitPurge, bind.DiskFullAdmitUnfence}, true},
		{"select_unfence", []bind.DiskFullClass{bind.DiskFullAdmitClient, bind.DiskFullAdmitUnfence}, true},
		{"unfence_alone", []bind.DiskFullClass{bind.DiskFullAdmitUnfence}, true},
		{"insert_unfence", []bind.DiskFullClass{bind.DiskFullRejectClient, bind.DiskFullAdmitUnfence}, false},
		{"unfence_then_select", []bind.DiskFullClass{bind.DiskFullAdmitUnfence, bind.DiskFullAdmitClient}, false},
		{"catalog_drop_in_data", []bind.DiskFullClass{bind.DiskFullAdmitCatalogDrop}, false},
		{"exempt_then_reject", []bind.DiskFullClass{bind.DiskFullAdmitClient, bind.DiskFullRejectClient}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var s TxSummary
			for _, c := range tc.classes {
				s.Add(c)
			}
			if got := s.AdmitData(); got != tc.want {
				t.Fatalf("AdmitData(%v) = %t, want %t", tc.classes, got, tc.want)
			}
		})
	}
}

func TestTxSummaryCatalogAllowlist(t *testing.T) {
	cases := []struct {
		name    string
		classes []bind.DiskFullClass
		want    bool
	}{
		{"single_drop", []bind.DiskFullClass{bind.DiskFullAdmitCatalogDrop}, true},
		{"multi_drop", []bind.DiskFullClass{bind.DiskFullAdmitCatalogDrop, bind.DiskFullAdmitCatalogDrop}, true},
		{"drop_then_reject", []bind.DiskFullClass{bind.DiskFullAdmitCatalogDrop, bind.DiskFullRejectClient}, false},
		{"reject_then_drop", []bind.DiskFullClass{bind.DiskFullRejectClient, bind.DiskFullAdmitCatalogDrop}, false},
		{"data_admit_in_catalog", []bind.DiskFullClass{bind.DiskFullAdmitClient}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var s TxSummary
			for _, c := range tc.classes {
				s.Add(c)
			}
			if got := s.AdmitCatalog(); got != tc.want {
				t.Fatalf("AdmitCatalog(%v) = %t, want %t", tc.classes, got, tc.want)
			}
		})
	}
}

func TestCheckIdempotencyTTLAndAdmitStep(t *testing.T) {
	if err := CheckIdempotencyTTL(true, true, MaxIdempotencyTTL); err != nil {
		t.Fatalf("TTL at 1h should pass: %v", err)
	}
	if err := CheckIdempotencyTTL(true, false, 2*MaxIdempotencyTTL); err != nil {
		t.Fatalf("no key should pass: %v", err)
	}
	if err := CheckIdempotencyTTL(false, true, 2*MaxIdempotencyTTL); err != nil {
		t.Fatalf("not full should pass: %v", err)
	}
	err := CheckIdempotencyTTL(true, true, MaxIdempotencyTTL+time.Second)
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.DiskFull {
		t.Fatalf("TTL over 1h while full = %v, want DISK_FULL", err)
	}

	parsed, perr := syntax.Parse("SELECT 1")
	if perr != nil {
		t.Fatal(perr)
	}
	var sum TxSummary
	if err := AdmitStep(true, false, &sum, bind.DiskFullRejectClient, parsed.Statement); err == nil {
		t.Fatal("expected DISK_FULL rejection")
	}
	if !sum.AdmitData() {
		t.Fatal("rejected AdmitStep must not mutate summary")
	}
	if got := IsFull(Normalize(nil)); got {
		t.Fatal("Normalize(nil) must report false")
	}
}

func TestConstructorsRecordRejectedScene(t *testing.T) {
	for _, tc := range []struct {
		name string
		make func() error
	}{
		{"Err", func() error { return Err(dberr.Sprintf("rejected")) }},
		{"ErrIdempotencyTTL", func() error { return ErrIdempotencyTTL(2 * MaxIdempotencyTTL) }},
	} {
		before := testport.SceneCount(testport.DiskFullRejected)
		if err := tc.make(); err == nil {
			t.Fatalf("%s returned no error", tc.name)
		}
		if got := testport.SceneCount(testport.DiskFullRejected) - before; testport.Enabled && got != 1 {
			t.Errorf("%s: disk_full_rejected delta = %d, want 1", tc.name, got)
		}
	}
}
