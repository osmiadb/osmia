//go:build osmiatest

package harness

import (
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
)

func TestBackupKillInBaseUploadHoldBeforeBump3(t *testing.T) {
	if !*processesFlag {
		t.Skip("pass -processes to run backup variant 1 forced-order regression test")
	}
	res := &Result{Seed: Seed(8786345211648201959), LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
	injected, err := runBackupKillInBaseUpload(Context(t), t.TempDir(), res.Seed, nil, res, true)
	if err != nil {
		t.Fatalf("runBackupKillInBaseUpload: %v", err)
	}
	if injected != 1 {
		t.Fatalf("injected = %d, want 1", injected)
	}
	if len(res.Violations) != 0 {
		t.Fatalf("unexpected violations: %+v", res.Violations)
	}
	if res.Scenes[SceneBackupKillInBaseUpload] != 1 {
		t.Fatalf("missing scene %s: %+v", SceneBackupKillInBaseUpload, res.Scenes)
	}
	if res.Scenes[SceneBackupRetentionGC] != 1 {
		t.Fatalf("missing scene %s: %+v", SceneBackupRetentionGC, res.Scenes)
	}
}

func TestBackupCopyAndRollbackFaultRuns(t *testing.T) {
	if !*processesFlag {
		t.Skip("pass -processes to run backup copy and rollback fault variant tests")
	}
	for _, tc := range []struct {
		name   string
		scenes []string
		run    backupFaultDriver
	}{
		{"copy_next_to_server", []string{SceneBackupCopyRefused}, backupCopyNextToServerFaultRun},
		{"rollback_to_snapshot", []string{SceneBackupRollbackRefused}, backupRollbackToSnapshotFaultRun},
		{"takeover_kill_copy_retention", []string{SceneBackupTakeover}, backupTakeoverFaultRun},
		{"torn_upload_and_contention", []string{SceneBackupTornUploadRetried, SceneBackupDestinationInUse}, backupTornUploadAndContentionFaultRun},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := &Result{Seed: Seed(1), LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
			injected, err := tc.run(Context(t), t.TempDir(), res.Seed, nil, res)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if injected != 1 {
				t.Fatalf("injected = %d, want 1", injected)
			}
			if len(res.Violations) != 0 {
				t.Fatalf("unexpected violations: %+v", res.Violations)
			}
			for _, scene := range tc.scenes {
				if res.Scenes[scene] != 1 {
					t.Fatalf("missing scene %s: %+v", scene, res.Scenes)
				}
			}
		})
	}
}
