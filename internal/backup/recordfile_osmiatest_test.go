//go:build osmiatest

package backup

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
)

func TestFileRecordAndDataDirSyncDurability(t *testing.T) {
	t.Run("save_rename_is_durable", func(t *testing.T) {
		base := vfs.NewMem()
		if err := base.Mkdir("/data"); err != nil {
			t.Fatal(err)
		}
		rec := vfs.NewRecording(base)
		want := []byte("durable-backup-state")
		if err := NewFileRecord(rec, "/data").Save(want); err != nil {
			t.Fatalf("Save: %v", err)
		}
		crashed, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
		if err != nil {
			t.Fatal(err)
		}
		got, err := vfs.ReadFile(crashed, "/data/"+RecordFile)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("after power loss, backup-state = (%q, %v), want %q", got, err, want)
		}
	})

	t.Run("remove_is_durable", func(t *testing.T) {
		base := vfs.NewMem()
		if err := base.Mkdir("/data"); err != nil {
			t.Fatal(err)
		}
		if err := NewFileRecord(base, "/data").Save([]byte("existing-backup-state")); err != nil {
			t.Fatalf("seed Save: %v", err)
		}
		rec := vfs.NewRecording(base)
		if err := NewFileRecord(rec, "/data").Remove(); err != nil {
			t.Fatalf("Remove: %v", err)
		}
		crashed, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := crashed.Stat("/data/" + RecordFile); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("after power loss, removed backup-state returned: %v", err)
		}
	})

	t.Run("new_data_dir_parent_sync_is_durable", func(t *testing.T) {
		base := vfs.NewMem()
		if err := base.Mkdir("/srv"); err != nil {
			t.Fatal(err)
		}
		rec := vfs.NewRecording(base)
		if _, err := makeDataDirTrack(rec, "/srv/deep/data"); err != nil {
			t.Fatalf("makeDataDirTrack: %v", err)
		}
		crashed, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range []string{"/srv/deep", "/srv/deep/data"} {
			if info, err := crashed.Stat(p); err != nil || !info.IsDir() {
				t.Fatalf("after power loss, %s = (%v, %v), want dir", p, info, err)
			}
		}
	})

	t.Run("claim_step3_record_is_durable_before_send", func(t *testing.T) {
		base := vfs.NewMem()
		if err := base.Mkdir("/srv"); err != nil {
			t.Fatal(err)
		}
		rec := vfs.NewRecording(base)
		mem := objstore.NewMem()
		var crashedState []byte
		hooked := &claimHookStore{
			Store: mem,
			onPutOnce: func(_ context.Context, key backupfmt.ObjectKey, _ []byte) (bool, error) {
				if key == backupfmt.FirstItemKey() {
					crashed, cerr := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
					if cerr != nil {
						t.Errorf("Crash before send: %v", cerr)
						return false, nil
					}
					data, rerr := vfs.ReadFile(crashed, "/srv/new/"+RecordFile)
					if rerr != nil {
						t.Errorf("backup-state missing on crashed disk before send: %v", rerr)
						return false, nil
					}
					crashedState = data
				}
				return false, nil
			},
		}
		if _, err := Claim(t.Context(), ClaimConfig{
			Store: hooked, URL: "mem://dest", Records: newClaimRecords(rec, "/srv/new"),
			FS: rec, Dir: "/srv/new", Clock: clock.Real{},
		}); err != nil {
			t.Fatalf("Claim: %v", err)
		}
		if len(crashedState) == 0 {
			t.Fatal("crashed backup-state before send was empty")
		}
	})
}
