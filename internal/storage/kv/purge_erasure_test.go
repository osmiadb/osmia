package kv_test

import (
	"bytes"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func TestPurgeTenantJobSpansTrigger24hRangeDeletedRewrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := ownerFixed()
		f.Level0MergeRuns = 16
		f.DataFileSizeTarget = 64 << 10
		f.MemtableSize = 2 << 20
		fsys := vfs.NewMem()
		s, ex, v := openOwned(t, fsys, f, nil)

		tn1 := keyspace.ForTenant(ids.TenantTypeID(70000), "t1")
		tn2 := keyspace.ForTenant(ids.TenantTypeID(70000), "t2")
		jid1, err := ids.JobIDFromBytes([]byte{0x01, 0x95, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01})
		if err != nil {
			t.Fatal(err)
		}
		jid2, err := ids.JobIDFromBytes([]byte{0x01, 0x95, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x02})
		if err != nil {
			t.Fatal(err)
		}

		mustKey := func(k []byte, err error) []byte {
			if err != nil {
				t.Fatal(err)
			}
			return k
		}
		termKey1 := mustKey(keyspace.TenantJobKey(tn1, jid1))
		activeKey1 := mustKey(keyspace.ActiveDmlJobKey(tn1, jid1))
		payloadKey1 := mustKey(keyspace.JobPayloadKey(tn1, jid1))
		cursorKey1 := mustKey(keyspace.JobRowCursorKey(tn1, jid1))
		stmtKey1 := mustKey(keyspace.JobStatementKey(tn1, jid1))

		termKey2 := mustKey(keyspace.TenantJobKey(tn2, jid2))
		cursorKey2 := mustKey(keyspace.JobRowCursorKey(tn2, jid2))

		canaryTerm := []byte("CANARY_T1_TERM_0x28_SECRET_99999")
		canaryActive := []byte("CANARY_T1_ACTIVE_0x2a_SECRET_8888")
		canaryPayload := append([]byte("CANARY_T1_PAYLOAD_0x2b01_"), bytes.Repeat([]byte("P"), (1<<20)-32)...)
		canaryCursorV1 := []byte("CANARY_T1_CURSOR_V1_0x2b02_OLD_PK")
		canaryCursorV2 := []byte("CANARY_T1_CURSOR_V2_0x2b02_MID_PK")
		canaryCursorV3 := []byte("CANARY_T1_CURSOR_V3_0x2b02_NEW_PK")
		canaryStmt := []byte("CANARY_T1_STMT_0x2b03_NORMALIZED")
		sentinelT2 := []byte("SENTINEL_T2_SURVIVES_PURGE_777777")

		// Write initial t1 (0x28, 0x2a, 0x2b 0x01/0x02-v1/0x03) and t2 records, then flush to SSTs.
		var b1 kv.Batch
		b1.Set(termKey1, canaryTerm)
		b1.Set(activeKey1, canaryActive)
		b1.Set(payloadKey1, canaryPayload)
		b1.Set(cursorKey1, canaryCursorV1)
		b1.Set(stmtKey1, canaryStmt)
		b1.Set(termKey2, sentinelT2)
		b1.Set(cursorKey2, sentinelT2)
		b1.SetApplied([]byte("b1"))
		write(t, s, &b1)
		flush(t, s)

		// Overwrite 0x2b(0x02) across separate flushed SSTs so multiple historical PK cursor versions reside on disk.
		var b2 kv.Batch
		b2.Set(cursorKey1, canaryCursorV2)
		b2.SetApplied([]byte("b2"))
		write(t, s, &b2)
		flush(t, s)

		var b3 kv.Batch
		b3.Set(cursorKey1, canaryCursorV3)
		b3.SetApplied([]byte("b3"))
		write(t, s, &b3)
		flush(t, s)

		// Emit the exact 3 PURGE TENANT job spans (0x28, 0x2a, 0x2b) for tn1.
		sp28, err := keyspace.TenantJobSpan(tn1.Scope())
		if err != nil {
			t.Fatal(err)
		}
		sp2a, err := keyspace.ActiveDmlJobSpan(tn1.Scope())
		if err != nil {
			t.Fatal(err)
		}
		sp2b, err := keyspace.JobDataSpan(tn1.Scope())
		if err != nil {
			t.Fatal(err)
		}
		var purgeBatch kv.Batch
		purgeBatch.DeleteRange(sp28.Start, sp28.End)
		purgeBatch.DeleteRange(sp2a.Start, sp2a.End)
		purgeBatch.DeleteRange(sp2b.Start, sp2b.End)
		purgeBatch.SetApplied([]byte("purge"))
		write(t, s, &purgeBatch)
		flush(t, s)
		ex.RunUntilQuiet()

		stBefore := stats(t, s)
		if stBefore.DeletedDataFiles == 0 {
			t.Fatalf("after flushing PURGE range deletions, DeletedDataFiles = 0, want > 0: %+v", stBefore)
		}

		// Advance past the 20h urgent rewrite deadline (within the 24h SE-8 guarantee).
		backgroundtest.RunFor(t, ex, v, f.RewriteUrgentAge+time.Minute)
		ex.RunUntilQuiet()

		stAfter := stats(t, s)
		if stAfter.DeletedDataFiles != 0 {
			t.Fatalf("after 20h+ rewrite window, DeletedDataFiles = %d, want 0: %+v", stAfter.DeletedDataFiles, stAfter)
		}

		// Verify raw bytes of every SST file on disk contain zero t1 canary bytes (including all historical 0x2b(0x02) versions).
		canaries := []struct {
			name  string
			bytes []byte
		}{
			{"0x28 term", canaryTerm},
			{"0x2a active", canaryActive},
			{"0x2b(0x01) payload prefix", canaryPayload[:64]},
			{"0x2b(0x02) cursor v1", canaryCursorV1},
			{"0x2b(0x02) cursor v2", canaryCursorV2},
			{"0x2b(0x02) cursor v3", canaryCursorV3},
			{"0x2b(0x03) stmt", canaryStmt},
		}
		names, err := fsys.List("kv")
		if err != nil {
			t.Fatal(err)
		}
		foundT2 := false
		for _, name := range names {
			if !strings.HasSuffix(name, ".data") && !strings.HasSuffix(name, ".value") {
				continue
			}
			file, err := fsys.Open("kv/" + name)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := io.ReadAll(file)
			_ = file.Close()
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range canaries {
				if bytes.Contains(raw, c.bytes) {
					t.Fatalf("SST file %s still retains purged %s canary bytes after 24h rewrite", name, c.name)
				}
			}
			if bytes.Contains(raw, sentinelT2) {
				foundT2 = true
			}
		}
		if !foundT2 {
			t.Fatal("tenant t2 sentinel bytes disappeared from SST files")
		}
		view, err := s.View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = view.Close() }()
		for _, gone := range [][]byte{termKey1, activeKey1, payloadKey1, cursorKey1, stmtKey1} {
			if _, found, gerr := view.Get(gone); gerr != nil || found {
				t.Fatalf("purged key %x still readable: found=%t err=%v", gone, found, gerr)
			}
		}
		for _, kept := range [][]byte{termKey2, cursorKey2} {
			got, found, gerr := view.Get(kept)
			if gerr != nil || !found || !bytes.Equal(got, sentinelT2) {
				t.Fatalf("kept key %x = (%q, %t, %v), want %q", kept, got, found, gerr, sentinelT2)
			}
		}
	})
}
