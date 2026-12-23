//go:build osmiatest

package node

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func buildShardMap65(t *testing.T) shardmap.Map {
	t.Helper()
	const count = 65
	ranges := make([]shardmap.BucketRange, count)
	var next uint16
	for i := range count {
		width := uint16(keyspace.BucketCount / count)
		if i < keyspace.BucketCount%count {
			width++
		}
		ranges[i] = shardmap.BucketRange{
			Start:   next,
			End:     next + width,
			ShardID: shardmap.DataShardID(i + 1),
		}
		next += width
	}
	sm := shardmap.Map{Epoch: 1, Ranges: ranges}
	if err := sm.Validate(); err != nil {
		t.Fatalf("buildShardMap65 validate: %v", err)
	}
	return sm
}

func TestOpenAndLeadWith65RoutedShardsAndCrossCheck(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	sm := buildShardMap65(t)
	rawMap, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatalf("marshal 65-shard map: %v", err)
	}

	n, err := Open(withExecutor(t, Options{
		FS:              vfs.OS{},
		Dir:             dir,
		Clock:           clock.Real{},
		Stop:            h.Stop,
		InitialShardMap: rawMap,
	}))
	if err != nil {
		t.Fatalf("open 65-shard node: %v", err)
	}
	if len(n.shards) != 67 || len(n.dataShards) != 66 {
		_ = n.Close(context.Background(), false)
		t.Fatalf("shard counts = (%d total, %d data), want (67, 66)", len(n.shards), len(n.dataShards))
	}
	lead, err := n.Lead(t.Context())
	if err != nil {
		_ = n.Close(context.Background(), false)
		t.Fatalf("lead 65-shard node: %v", err)
	}
	if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
		{SQL: "CREATE TABLE items (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
	}, nil, nil); err != nil {
		_ = n.Close(context.Background(), false)
		t.Fatalf("DDL: %v", err)
	}
	// Find a tenant that genuinely routes to shard_65.
	typeID := tkTenant(t, lead, "probe").TypeID()
	var target tenant.Key
	var found65 bool
	for i := range 5000 {
		raw := fmt.Sprintf("t65-%d", i)
		if sm.ShardForTenant(typeID, raw) == "shard_65" {
			target, err = tenant.Parse(typeID, raw, "tenant ID")
			if err != nil {
				_ = n.Close(context.Background(), false)
				t.Fatal(err)
			}
			found65 = true
			break
		}
	}
	if !found65 {
		_ = n.Close(context.Background(), false)
		t.Fatal("failed to find tenant routing to shard_65")
	}
	if _, err := executeTx(lead, t.Context(), target, []queryprocessor.Step{
		{SQL: "INSERT INTO items (id) VALUES (65)"},
	}, nil, nil); err != nil {
		_ = n.Close(context.Background(), false)
		t.Fatalf("insert on shard_65: %v", err)
	}
	if n.byID["shard_65"].machine.AppliedLSN() == 0 {
		_ = n.Close(context.Background(), false)
		t.Fatal("shard_65 AppliedLSN stayed 0 after routed insert")
	}
	if err := n.Close(t.Context(), true); err != nil {
		t.Fatalf("close 65-shard node: %v", err)
	}

	// Reopen WITHOUT InitialShardMap: disk discovery finds all 65 tenant shards
	// sorted numerically (shard_9 < shard_10 < shard_65) and validates against 0x17.
	n2, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("reopen 65-shard node: %v", err)
	}
	wantData := make([]ids.ShardID, 65)
	for i := range 65 {
		wantData[i] = shardmap.DataShardID(i + 1)
	}
	gotData := make([]ids.ShardID, len(n2.router.data))
	for i, sh := range n2.router.data {
		gotData[i] = sh.ID()
	}
	if !slices.Equal(gotData, wantData) {
		_ = n2.Close(context.Background(), false)
		t.Fatalf("router data shards order mismatch: got len=%d first12=%v last=%v", len(gotData), gotData[:min(12, len(gotData))], gotData[len(gotData)-1])
	}
	lead2, err := n2.Lead(t.Context())
	if err != nil {
		_ = n2.Close(context.Background(), false)
		t.Fatalf("reopen lead 65-shard node: %v", err)
	}
	res, err := executeTx(lead2, t.Context(), target, []queryprocessor.Step{
		{SQL: "SELECT id FROM items WHERE id = 65"},
	}, nil, nil)
	if err != nil || len(res) != 1 || len(res[0].Rows) != 1 || res[0].Rows[0][0].AsInt64() != 65 {
		_ = n2.Close(context.Background(), false)
		t.Fatalf("select from shard_65 after reopen = (%+v, %v), want row 65", res, err)
	}
	if err := n2.Close(t.Context(), true); err != nil {
		t.Fatalf("close reopened 65-shard node: %v", err)
	}

	// Extra unreferenced shard directory must fail Lead with ErrDataCorrupted.
	extraDir := filepath.Join(dir, ShardsDir, "shard_66")
	if err := os.Mkdir(extraDir, 0o755); err != nil {
		t.Fatalf("mkdir extra shard_66: %v", err)
	}
	nExtra, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open with extra shard_66: %v", err)
	}
	_, err = nExtra.Lead(t.Context())
	_ = nExtra.Close(context.Background(), false)
	if !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("Lead with extra shard_66 = %v, want ErrDataCorrupted", err)
	}
	if err := os.RemoveAll(extraDir); err != nil {
		t.Fatalf("remove extra shard_66: %v", err)
	}

	// Non-canonical shard directory name must fail Open with ErrDataCorrupted.
	badDir := filepath.Join(dir, ShardsDir, "shard_01")
	if err := os.Mkdir(badDir, 0o755); err != nil {
		t.Fatalf("mkdir shard_01: %v", err)
	}
	_, err = Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("Open with non-canonical shard_01 = %v, want ErrDataCorrupted", err)
	}
	if err := os.RemoveAll(badDir); err != nil {
		t.Fatalf("remove shard_01: %v", err)
	}

	// Missing active shard directory must fail Lead with ErrDataCorrupted.
	missingDir := filepath.Join(dir, ShardsDir, "shard_65")
	backupDir := filepath.Join(t.TempDir(), "shard_65_bak")
	if err := os.Rename(missingDir, backupDir); err != nil {
		t.Fatalf("rename shard_65: %v", err)
	}
	nMissing, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open with missing shard_65: %v", err)
	}
	_, err = nMissing.Lead(t.Context())
	_ = nMissing.Close(context.Background(), false)
	if !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("Lead with missing shard_65 = %v, want ErrDataCorrupted", err)
	}
	if len(*codes) != 0 {
		t.Errorf("unexpected exit codes: %v", *codes)
	}
}
