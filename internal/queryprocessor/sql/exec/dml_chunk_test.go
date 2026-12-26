package exec

import (
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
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

	// Existing statement working memory (such as a 40 MiB materialized subquery)
	// must not shrink a chunk of small changed rows.
	_, smallTx := orderTable(t, 50, 64)
	smallPlan := planSQL(t, smallTx, "UPDATE t SET pad = $b", nil, false)
	memAcct := newMemAcct(t, nil)
	if err := memAcct.Hold(40 << 20); err != nil {
		t.Fatal(err)
	}
	resMem, err := ExecuteDMLChunk(smallTx, memAcct, smallPlan, bind.Values(types.StringValue("ok")), &pageTestLeader{}, DMLChunkOptions{
		AfterPK:       opt.None[[]byte](),
		MaxRows:       100,
		MaxReadBytes:  64 << 20,
		MaxWriteBytes: 64 << 20,
		FrozenNow:     frozen,
	})
	if err != nil {
		t.Fatalf("ExecuteDMLChunk(pre-held 40 MiB): %v", err)
	}
	if !resMem.ReachedEnd || resMem.ProcessedRows != 50 {
		t.Fatalf("pre-held 40 MiB chunk = %+v, want all 50 rows in 1 chunk", resMem)
	}

	// Wide changed rows still split once held changed-row bytes reach MemoryMax/2,
	// well before hitting MemoryMax (40 * 1 MiB < 64 MiB).
	_, wideTx := orderTable(t, 40, 64)
	widePlan := planSQL(t, wideTx, "UPDATE t SET pad = $b", nil, false)
	resWide, err := ExecuteDMLChunk(wideTx, newMemAcct(t, nil), widePlan, bind.Values(types.StringValue(strings.Repeat("w", 1<<20))), &pageTestLeader{}, DMLChunkOptions{
		AfterPK:       opt.None[[]byte](),
		MaxRows:       100,
		MaxReadBytes:  1 << 30,
		MaxWriteBytes: 1 << 30,
		FrozenNow:     frozen,
	})
	if err != nil {
		t.Fatalf("ExecuteDMLChunk(wide changed rows): %v", err)
	}
	if resWide.ReachedEnd || resWide.ProcessedRows == 0 || resWide.ProcessedRows >= 40 || !resWide.LastPK.IsSome() {
		t.Fatalf("wide changed rows chunk = %+v, want split before MemoryMax (0 < rows < 40, ReachedEnd=false)", resWide)
	}
}
