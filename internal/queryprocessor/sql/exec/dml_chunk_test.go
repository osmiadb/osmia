package exec

import (
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestExecuteDMLChunkReadWriteAndMemoryCaps(t *testing.T) {
	_, tx := orderTable(t, 6, 1024)
	pl := planSQL(t, tx, "UPDATE t SET pad = $b", nil, false)
	pv := bind.Values(types.StringValue(strings.Repeat("y", 1024)))
	frozen := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)

	// Tight MaxReadBytes splits after visiting fewer than 6 rows.
	resRead, err := ExecuteDMLChunk(tx, newMemAcct(t, nil), pl, pv, &pageTestLeader{}, DMLChunkOptions{
		AfterPK:       opt.None[[]byte](),
		MaxRows:       100,
		MaxReadBytes:  2500,
		MaxWriteBytes: 64 << 20,
		FrozenNow:     frozen,
	})
	if err != nil {
		t.Fatalf("ExecuteDMLChunk(MaxReadBytes): %v", err)
	}
	if resRead.ReachedEnd || resRead.ProcessedRows == 0 || resRead.ProcessedRows >= 6 || !resRead.LastPK.IsSome() {
		t.Fatalf("MaxReadBytes chunk = %+v, want partial chunk (0 < rows < 6, ReachedEnd=false)", resRead)
	}

	// Tight MaxWriteBytes splits after the first row whose estimated write exceeds the cap.
	resWrite, err := ExecuteDMLChunk(tx, newMemAcct(t, nil), pl, pv, &pageTestLeader{}, DMLChunkOptions{
		AfterPK:       opt.None[[]byte](),
		MaxRows:       100,
		MaxReadBytes:  64 << 20,
		MaxWriteBytes: 1500,
		FrozenNow:     frozen,
	})
	if err != nil {
		t.Fatalf("ExecuteDMLChunk(MaxWriteBytes): %v", err)
	}
	if resWrite.ReachedEnd || resWrite.ProcessedRows != 1 || !resWrite.LastPK.IsSome() {
		t.Fatalf("MaxWriteBytes chunk = %+v, want 1 row with ReachedEnd=false", resWrite)
	}

	// Statement working memory >= MemoryMax/2 splits before reaching MemoryMax.
	memAcct := newMemAcct(t, nil)
	if err := memAcct.Hold(account.MemoryMax / 2); err != nil {
		t.Fatal(err)
	}
	resMem, err := ExecuteDMLChunk(tx, memAcct, pl, bind.Values(types.StringValue(strings.Repeat("z", 1024))), &pageTestLeader{}, DMLChunkOptions{
		AfterPK:       opt.None[[]byte](),
		MaxRows:       100,
		MaxReadBytes:  64 << 20,
		MaxWriteBytes: 64 << 20,
		FrozenNow:     frozen,
	})
	if err != nil {
		t.Fatalf("ExecuteDMLChunk(MemoryMax/2): %v", err)
	}
	if resMem.ReachedEnd || resMem.ProcessedRows != 1 || !resMem.LastPK.IsSome() {
		t.Fatalf("MemoryMax/2 chunk = %+v, want 1 row with ReachedEnd=false", resMem)
	}
}
