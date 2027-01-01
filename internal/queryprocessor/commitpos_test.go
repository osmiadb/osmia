package queryprocessor

import (
	"crypto/sha256"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
)

func TestIdempotencyRecordsPersistCommitPosAcrossBatchEmitAndInteractive(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l,
		step(createIDs),
		step("CREATE STREAM ev (payload BYTES)"),
	)
	catVer := ids.CatalogVersion(lastState(t, e).CatalogVersion())

	// Batch ExecuteTx without EMIT (uses MarkCommitPos).
	bRun := &keyedRun{key: "batch-plain", ttl: time.Hour, hash: 1, response: "plain"}
	bRun.ran(t, l, step(insert1))
	bRec, ok := readRecord(t, e, "batch-plain")
	bPos, hasBPos := bRec.CommitPos.Get()
	if !ok || !hasBPos || bPos.LSN == 0 || bPos.CatalogVersion != catVer || bPos.ShardMapEpoch != 1 {
		t.Fatalf("batch plain record = (%+v, ok=%v), want LSN>0 cat=%d epoch=1", bRec, ok, catVer)
	}
	bReplay := &keyedRun{key: "batch-plain", ttl: time.Hour, hash: 1, response: "ignored"}
	bReplay.replayed(t, l, "plain", step(insert2))

	// Batch ExecuteTx with plain EMIT (no deferred RETURNING; uses MarkCommitPos).
	eRun := &keyedRun{key: "batch-emit", ttl: time.Hour, hash: 2, response: "emitted"}
	eRun.ran(t, l, step("EMIT INTO ev (payload) VALUES (X'0102')"))
	eRec, ok := readRecord(t, e, "batch-emit")
	ePos, hasEPos := eRec.CommitPos.Get()
	if !ok || !hasEPos || ePos.LSN <= bPos.LSN || ePos.CatalogVersion != catVer || ePos.ShardMapEpoch != 1 {
		t.Fatalf("batch emit record = (%+v, ok=%v), want LSN>%d cat=%d epoch=1", eRec, ok, bPos.LSN, catVer)
	}
	eReplay := &keyedRun{key: "batch-emit", ttl: time.Hour, hash: 2, response: "ignored"}
	eReplay.replayed(t, l, "emitted", step("EMIT INTO ev (payload) VALUES (X'0304')"))

	// Batch ExecuteTx with deferred RETURNING EMIT (uses EmitCompletion CompleteEmitRecord).
	dRun := &keyedRun{key: "batch-emit-ret", ttl: time.Hour, hash: 3, response: "emitted-ret"}
	dRun.ran(t, l, step("EMIT INTO ev (payload) VALUES (X'0506') RETURNING _seq"))
	dRec, ok := readRecord(t, e, "batch-emit-ret")
	dPos, hasDPos := dRec.CommitPos.Get()
	if !ok || !hasDPos || dPos.LSN <= ePos.LSN || dPos.CatalogVersion != catVer || dPos.ShardMapEpoch != 1 {
		t.Fatalf("batch emit deferred returning record = (%+v, ok=%v), want LSN>%d cat=%d epoch=1", dRec, ok, ePos.LSN, catVer)
	}
	dReplay := &keyedRun{key: "batch-emit-ret", ttl: time.Hour, hash: 3, response: "ignored"}
	dReplay.replayed(t, l, "emitted-ret", step("EMIT INTO ev (payload) VALUES (X'0708') RETURNING _seq"))

	// Interactive CommitTx (uses MarkCommitPos).
	ik, _ := interactiveKey("inter-plain", "inter")
	if err := commitWith(t, l, ik, step(insert2)); err != nil {
		t.Fatalf("interactive commit: %v", err)
	}
	iRec, ok := readRecord(t, e, "inter-plain")
	iPos, hasIPos := iRec.CommitPos.Get()
	if !ok || !hasIPos || iPos.LSN <= dPos.LSN || iPos.CatalogVersion != catVer || iPos.ShardMapEpoch != 1 {
		t.Fatalf("interactive record = (%+v, ok=%v), want LSN>%d cat=%d epoch=1", iRec, ok, dPos.LSN, catVer)
	}
	ikAgain, got := interactiveKey("inter-plain", "ignored")
	ikAgain.Hash = [sha256.Size]byte{1}
	if err := l.Transaction(t.Context(), Begin{Key: ikAgain, Cap: internalcap.MintLoopbackDataTx()}, func(*Interactive) (End, error) {
		t.Fatal("replayed interactive transaction executed body")
		return Commit, nil
	}); err != nil || !got.got || got.response != "inter" {
		t.Fatalf("interactive replay = (%v, %+v), want replayed \"inter\"", err, got)
	}
}
