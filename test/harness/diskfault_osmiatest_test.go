//go:build osmiatest

package harness

import (
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
)

func TestInjectorScopesSE10ToFailedStoreRoot(t *testing.T) {
	run := func(t *testing.T, laterPath string, wantViolation bool) {
		t.Helper()
		var got string
		in, err := newInjector([]DiskFault{{Op: DiskWrite, File: "6.tmp", After: 0, Errno: syscall.EIO}}, nil, func(what string) {
			got = what
		})
		if err != nil {
			t.Fatal(err)
		}
		injectErr := in.inject(vfs.ClassWrite, "/tmp/data/shards/shard_0/kv/6.tmp")
		if injectErr == nil {
			t.Fatal("inject on target write returned nil error")
		}
		in.broke(injectErr)
		if err := in.inject(vfs.ClassWrite, laterPath); err != nil {
			t.Fatalf("unexpected injected error on later write: %v", err)
		}
		if wantViolation && got == "" {
			t.Fatalf("later write to same store %q produced no violation, want one", laterPath)
		}
		if !wantViolation && got != "" {
			t.Fatalf("later write to unrelated store %q produced unexpected violation: %s", laterPath, got)
		}
	}

	t.Run("ignores_other_shard_store", func(t *testing.T) {
		run(t, "/tmp/data/shards/shard_5/kv/2.tmp", false)
	})
	t.Run("flags_same_shard_store_direct_file", func(t *testing.T) {
		run(t, "/tmp/data/shards/shard_0/kv/7.tmp", true)
	})
	t.Run("flags_same_shard_store_nested_file", func(t *testing.T) {
		run(t, "/tmp/data/shards/shard_0/kv/tmp/1.tmp", true)
	})
}
