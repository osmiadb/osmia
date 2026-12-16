package node

import (
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The defect switches of the test-only build that a test turns on through
// the port of the defects, also in a server process. Each one breaks one
// promise of the node, so that a test shows that a check reports the break.
// The release build has none of them. The switch defectAlterRewritesRows
// and its scan of the rows are only in the test-only build. The code of
// another switch whose break takes more than one line is only in the
// test-only build too, and the release build has a stub in its place.
const (
	// defectSyncFromDiffSkipsDroppedSpans makes a sync of the catalog by the
	// difference of two catalogs leave out the range deletions of the
	// dropped and changed objects.
	defectSyncFromDiffSkipsDroppedSpans = "sync_from_diff_skips_dropped_spans"
	// defectSealDropsARow leaves the first row of each tenant out of a
	// seal.
	defectSealDropsARow = "cpart_seal_drops_a_row"
	// defectNonDeterministicBytes writes the count of the seals of the
	// process as the size of each row.
	defectNonDeterministicBytes = "cpart_non_deterministic_bytes"
	// defectReadSkipsChecksums makes a read of a .cpart file that failed
	// its checksum not stop the process, and the State Machine then retires
	// the file in a rewrite.
	defectReadSkipsChecksums = "cpart_read_skips_checksums"
	// defectConsumerColdStartIgnoresInflight makes the pass of the
	// transitions skip the expiry of the deliveries of a Consumer whose
	// state it has not loaded since a restart.
	defectConsumerColdStartIgnoresInflight = "consumer_cold_start_ignores_inflight"
	// defectScheduleFiresBeforeScheduledAt makes the pass of the
	// transitions fire a Schedule whose next scheduled time did not come.
	defectScheduleFiresBeforeScheduledAt = "schedule_fires_before_scheduled_at"
	// defectScheduleFiresWhilePaused makes the pass of the transitions fire
	// a paused Schedule.
	defectScheduleFiresWhilePaused = "schedule_fires_while_paused"
	// defectRouteWrongShard routes a request with a tenant ID to another
	// Data Shard than the ShardMap gives the tenant.
	defectRouteWrongShard = "route_tenant_to_wrong_shard"
	// defectIgnoreMinCatalogVer makes a request to a Data Shard skip the
	// catch-up of the catalog of the shard to Meta before its snapshot.
	defectIgnoreMinCatalogVer = "ignore_min_catalog_version"
	// defectNodeKeepsStaleState makes an install of a snapshot keep the
	// history of the writes of the SHARED tables and the catalog changes of
	// the CatalogSyncer from before the snapshot.
	defectNodeKeepsStaleState = "node_keeps_stale_state_on_snapshot"
	// defectReordersGroupEvents makes a send of the outbox send the events
	// that it read of a group in the reverse order of the group.
	defectReordersGroupEvents = "outbox_reorders_group_events"
	// defectSkipsHLCAdvance makes a send of the outbox not ask the receiver
	// for a commit time after the commit times of its events. The
	// Adjudicator then stores such events with the same switch.
	defectSkipsHLCAdvance = "outbox_skips_hlc_advance"
)

// sealCount counts the seals of the process, for the defect
// defectNonDeterministicBytes.
var sealCount atomic.Uint32

// defectOn reports whether the defect switch name is on. It is false in the
// release build.
func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
