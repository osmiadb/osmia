package check

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestDMLJobKeyPlacementAndSyncRules(t *testing.T) {
	sm := shardmap.Default()
	smEnc, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatal(err)
	}
	jid, err := ids.ParseJobID("019512ef-0000-7000-8000-0000000000cc")
	if err != nil {
		t.Fatal(err)
	}
	tn := keyspace.ForTenant(1, "tenant-a")
	owner := sm.ShardForTenant(1, "tenant-a")
	wrong := shardmap.GlobalID
	for _, id := range shardIDs() {
		if id != shardmap.MetaID && id != shardmap.GlobalID && id != owner {
			wrong = id
			break
		}
	}

	mustKey := func(fn func() ([]byte, error)) string {
		t.Helper()
		b, err := fn()
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	jobKey := string(keyspace.JobKey(jid))
	tenantJobKey := mustKey(func() ([]byte, error) { return keyspace.TenantJobKey(tn, jid) })
	leaseKey := string(keyspace.TableJobLeaseKey(10, owner))
	leaseValBytes, err := keyspace.EncodeTableJobLeaseEpoch(ids.LeaseEpoch(3))
	if err != nil {
		t.Fatal(err)
	}
	leaseVal := string(leaseValBytes)
	activeTnKey := mustKey(func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn, jid) })
	activeGlobalKey := mustKey(func() ([]byte, error) { return keyspace.ActiveDmlJobKey(keyspace.NoTenant(), jid) })
	dataTnKey := mustKey(func() ([]byte, error) { return keyspace.JobPayloadKey(tn, jid) })
	dataGlobalKey := mustKey(func() ([]byte, error) { return keyspace.JobPayloadKey(keyspace.NoTenant(), jid) })

	// Valid placement produces zero SH-1 violations.
	valid := map[ids.ShardID]history.Model{
		shardmap.MetaID: {Tables: map[string]string{
			string(keyspace.ShardMapKey()): string(smEnc),
			jobKey:                         "meta-job",
			leaseKey:                       leaseVal,
			dataGlobalKey:                  "meta-cross-payload",
		}},
		shardmap.GlobalID: {Tables: map[string]string{
			jobKey:          "global-job",
			activeGlobalKey: "global-active",
			dataGlobalKey:   "global-payload",
		}},
		owner: {Tables: map[string]string{
			tenantJobKey: "tn-terminal",
			activeTnKey:  "tn-active",
			dataTnKey:    "tn-payload",
		}},
	}
	if vs := CheckShardPlacement(valid, nil); len(vs) != 0 {
		t.Fatalf("valid placement reported SH-1 violations: %v", vs)
	}

	// Each misplaced key must trigger SH-1.
	badCases := []struct {
		name  string
		shard ids.ShardID
		key   string
		val   string
	}{
		{"job on tenant shard", owner, jobKey, "v"},
		{"tenant_job on meta", shardmap.MetaID, tenantJobKey, "v"},
		{"tenant_job on global", shardmap.GlobalID, tenantJobKey, "v"},
		{"tenant_job on wrong shard", wrong, tenantJobKey, "v"},
		{"table_job_lease on global", shardmap.GlobalID, leaseKey, leaseVal},
		{"table_job_lease on tenant shard", owner, leaseKey, leaseVal},
		{"table_job_lease zero epoch", shardmap.MetaID, leaseKey, string(make([]byte, 8))},
		{"active_dml_job on meta", shardmap.MetaID, activeGlobalKey, "v"},
		{"active_dml_job tenant on global", shardmap.GlobalID, activeTnKey, "v"},
		{"active_dml_job global on tenant shard", owner, activeGlobalKey, "v"},
		{"job_data tenant on meta", shardmap.MetaID, dataTnKey, "v"},
		{"job_data tenant on wrong shard", wrong, dataTnKey, "v"},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			layers := map[ids.ShardID]history.Model{
				shardmap.MetaID: {Tables: map[string]string{string(keyspace.ShardMapKey()): string(smEnc)}},
			}
			m := layers[tc.shard]
			if m.Tables == nil {
				m.Tables = map[string]string{}
			}
			m.Tables[tc.key] = tc.val
			layers[tc.shard] = m
			vs := CheckShardPlacement(layers, nil)
			if len(vs) == 0 || vs[0].Invariant != "SH-1" {
				t.Fatalf("%s: got violations %v, want SH-1", tc.name, vs)
			}
		})
	}

	// SH-3 rejects 0x28..0x2b inside a Data Shard catalog sync entry.
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{"tenant_job", []byte(tenantJobKey)},
		{"table_job_lease", []byte(leaseKey)},
		{"active_dml_job", []byte(activeGlobalKey)},
		{"job_data", []byte(dataGlobalKey)},
	} {
		t.Run("SH-3/"+tc.name, func(t *testing.T) {
			metaEntry, err := logentry.EncodeEntry(logentry.Entry{
				LeaderTime: ids.StampOf(time.Unix(100, 0).UTC()),
				Mutations:  []logentry.Mutation{logentry.TablePut{Key: keyspace.IdCounterKey(), Value: []byte{1}}},
			})
			if err != nil {
				t.Fatal(err)
			}
			syncEntry, err := logentry.EncodeEntry(logentry.Entry{
				LeaderTime:     ids.StampOf(time.Unix(101, 0).UTC()),
				CatalogVersion: 1,
				Mutations:      []logentry.Mutation{logentry.TablePut{Key: tc.key, Value: []byte("bad")}},
			})
			if err != nil {
				t.Fatal(err)
			}
			frames := []commitlog.FrameEntry{
				{ShardID: shardmap.MetaID, LSN: 1, Data: metaEntry},
				{ShardID: shardmap.GlobalID, LSN: 1, Data: syncEntry},
			}
			vs := CheckCatalogSync(frames, nil)
			if len(vs) == 0 || vs[0].Invariant != "SH-3" {
				t.Fatalf("SH-3 %s: got violations %v, want SH-3", tc.name, vs)
			}
		})
	}
}

func TestMergeShardLayersPreservesMetaJobData(t *testing.T) {
	metaJobID, err := ids.ParseJobID("019512ef-0000-7000-8000-0000000000aa")
	if err != nil {
		t.Fatal(err)
	}
	globalJobID, err := ids.ParseJobID("019512ef-0000-7000-8000-0000000000bb")
	if err != nil {
		t.Fatal(err)
	}
	metaDataKey, err := keyspace.JobPayloadKey(keyspace.NoTenant(), metaJobID)
	if err != nil {
		t.Fatal(err)
	}
	globalDataKey, err := keyspace.JobPayloadKey(keyspace.NoTenant(), globalJobID)
	if err != nil {
		t.Fatal(err)
	}
	metaTenantDataKey, err := keyspace.JobPayloadKey(keyspace.ForTenant(1, "tenant-a"), metaJobID)
	if err != nil {
		t.Fatal(err)
	}
	metaJobKey := string(keyspace.JobKey(metaJobID))
	leaseKey := string(keyspace.TableJobLeaseKey(10, shardmap.DataShardID(1)))
	leaseVal, err := keyspace.EncodeTableJobLeaseEpoch(ids.LeaseEpoch(3))
	if err != nil {
		t.Fatal(err)
	}
	out, vs := MergeShardLayers(map[ids.ShardID]history.Model{
		shardmap.MetaID: {Tables: map[string]string{
			string(metaDataKey):       "meta-payload",
			string(metaTenantDataKey): "misplaced-tenant-payload",
			metaJobKey:                "meta-job",
			leaseKey:                  string(leaseVal),
		}},
		shardmap.GlobalID: {Tables: map[string]string{
			string(globalDataKey): "global-payload",
		}},
	})
	if len(vs) != 0 {
		t.Fatalf("MergeShardLayers reported unexpected violations: %v", vs)
	}
	if got := out.Tables[string(metaDataKey)]; got != "meta-payload" {
		t.Errorf("meta tenantless job_data = %q, want %q", got, "meta-payload")
	}
	if got := out.Tables[string(globalDataKey)]; got != "global-payload" {
		t.Errorf("global tenantless job_data = %q, want %q", got, "global-payload")
	}
	if got := out.Tables[metaJobKey]; got != "meta-job" {
		t.Errorf("meta job = %q, want %q", got, "meta-job")
	}
	if got := out.Tables[leaseKey]; got != string(leaseVal) {
		t.Errorf("meta table_job_lease = %x, want %x", got, leaseVal)
	}
	if _, leaked := out.Tables[string(metaTenantDataKey)]; leaked {
		t.Error("MergeShardLayers preserved misplaced tenant-scoped job_data from Meta")
	}
}
