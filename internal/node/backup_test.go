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
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
)

func TestVerifyMarkerAtBootRejectsBeforeStartingAutonomousWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		foreignID, err := ids.NewDatabaseID(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := backupfmt.EncodeMarker(backupfmt.Marker{
			DatabaseID: foreignID,
			CreatedAt:  backupfmt.UnixNanos(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()),
		})
		if err != nil {
			t.Fatal(err)
		}
		env, err := backupfmt.EncodeEnvelope(foreignID, payload)
		if err != nil {
			t.Fatal(err)
		}
		mem := objstore.NewMem()
		if err := mem.Put(t.Context(), backupfmt.MarkerKey(), env); err != nil {
			t.Fatal(err)
		}

		h, _, _ := testHalter()
		o := withExecutor(t, Options{
			InMemory: true,
			Clock:    clock.Real{},
			Stop:     h.Stop,
			Backup: &backup.Options{
				Store:     mem,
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
		if _, ok := errors.AsType[*backup.MarkerError](err); !ok {
			t.Fatalf("node.Lead = %v, want *backup.MarkerError", err)
		}
		if n.leader != nil {
			t.Fatalf("n.leader set despite VerifyMarkerAtBoot rejection")
		}
		if n.removal != nil {
			t.Fatalf("n.removal started despite VerifyMarkerAtBoot rejection")
		}
		for _, sh := range n.shards {
			if sh.watch != nil {
				t.Fatalf("watchLeaderships started for shard %q despite VerifyMarkerAtBoot rejection", sh.id)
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
				strings.HasPrefix(name, "outbox delivery ") {
				t.Fatalf("background task %q ran despite VerifyMarkerAtBoot rejection", name)
			}
		}
	})
}
