package node

import (
	"crypto/rand"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/process/halt"
)

// Compile-time check that *backup.TakenOverError satisfies halt.Ended.
var _ halt.Ended = (*backup.TakenOverError)(nil)

func TestVerifyDestinationAtBootRejectsBeforeStartingAutonomousWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		foreignID, err := ids.NewDatabaseID(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		foreignHistID, err := ids.NewHistoryID(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		foreignDH, err := ids.NewDatabaseHistory(foreignID, 1, foreignHistID)
		if err != nil {
			t.Fatal(err)
		}
		itemID, err := backupfmt.NewItemID(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := backupfmt.EncodeLogItem(backupfmt.StartItem{
			Version:   backupfmt.LogItemVersion,
			ID:        itemID,
			WrittenAt: backupfmt.UnixNanos(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()),
			Identity:  foreignDH,
			Current:   backupfmt.HistoryRef{Index: 1, ID: foreignHistID},
		})
		if err != nil {
			t.Fatal(err)
		}
		env, err := backupfmt.EncodeEnvelope(foreignID, payload)
		if err != nil {
			t.Fatal(err)
		}
		mem := objstore.NewMem()
		if err := mem.Put(t.Context(), backupfmt.FirstItemKey(), env); err != nil {
			t.Fatal(err)
		}

		h, _, _ := testHalter()
		o := withExecutor(t, Options{
			FS:    vfs.NewMem(),
			Dir:   "/data",
			Clock: clock.Real{},
			Stop:  h.Stop,
			Backup: &backup.Options{
				Store:     mem,
				URL:       "mem://foreign",
				Retention: time.Hour,
			},
		})
		n, err := Open(o)
		if err != nil {
			t.Fatalf("node.Open: %v", err)
		}
		t.Cleanup(func() {
			if cerr := n.Close(t.Context(), false); cerr != nil {
				t.Errorf("node.Close: %v", cerr)
			}
		})

		_, err = n.Lead(t.Context())
		if _, ok := errors.AsType[*backup.DestinationError](err); !ok {
			t.Fatalf("node.Lead = %v, want *backup.DestinationError", err)
		}
		if n.leader != nil {
			t.Fatalf("n.leader set despite VerifyDestinationAtBoot rejection")
		}
		if n.removal != nil {
			t.Fatalf("n.removal started despite VerifyDestinationAtBoot rejection")
		}
		for _, sh := range n.shards {
			if sh.watch != nil {
				t.Fatalf("watchLeaderships started for shard %q despite VerifyDestinationAtBoot rejection", sh.id)
			}
		}
		ran := n.o.Executor.RunUntilQuiet()
		for name := range ran {
			if name == "stream transitions" ||
				name == "position retirement" ||
				name == "stream rewrite" ||
				name == "outbox upkeep" ||
				name == "idempotency removal" ||
				name == "backup" ||
				strings.HasPrefix(name, "outbox delivery ") ||
				strings.HasPrefix(name, "consumer") {
				t.Fatalf("autonomous worker %q ran despite VerifyDestinationAtBoot rejection", name)
			}
		}
	})
}

func TestTakenOverErrorHaltsWithExitCode3(t *testing.T) {
	dbID, err := ids.NewDatabaseID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	h, lines, codes := testHalter()
	err = h.Stop(t.Context(), &backup.TakenOverError{
		DatabaseID: dbID,
		OwnHistory: 1,
		NewHistory: 3,
	})
	if he, ok := errors.AsType[*halt.Error](err); !ok || he.Event != "backup_superseded" {
		t.Fatalf("Stop returned %#v, want *halt.Error of backup_superseded", err)
	}
	if len(*codes) != 1 || (*codes)[0] != 3 {
		t.Fatalf("halt exit codes = %v, want [3]", *codes)
	}
	if !strings.Contains(lines.String(), `"event":"backup_superseded"`) ||
		!strings.Contains(lines.String(), `"history_number":1`) ||
		!strings.Contains(lines.String(), `"superseded_by_history":3`) {
		t.Fatalf("unexpected log line: %s", lines.String())
	}
}
