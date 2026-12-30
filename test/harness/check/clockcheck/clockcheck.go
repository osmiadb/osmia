// Package clockcheck independently validates all clock rules over committed
// entries, harness-recorded clock moves (set, advance, shift), harness elapsed
// monotonic time, operations, and Consumer records without importing any server
// rule code.
//
// Invariants:
//   - Every external observation is bracketed by lower and upper bounds derived
//     from recorded history events and harness clock moves; a violation is
//     reported only when no valid time within those bounds explains the entry.
//   - Stamp and date (TX-7): stamps strictly increase per shard; entry date is
//     never after stamp; entry date matches a harness-set wall clock (or real
//     clock before the first move) plus elapsed time when lives are provided;
//     the raw protobuf date_micros field is present only when it differs from
//     leader_time.
//   - Bounded age deletion: every age-based deletion (table TTL via
//     TTLDeletions, Stream max_age, DLQ dead_letter_max_age, completed_event
//     completed_max_age, and idempotency record deletion or second execution)
//     occurs only after its deadline on both W and the largest D allowed by the
//     model (D starts at W on boot of an empty database or after an unclean
//     kill when no uptime file is guaranteed, persists across clean restarts,
//     and grows by at most 25 * delta_M toward W).
//   - Running time: every delivery ending without a settlement ran for at least
//     its ack_wait on M since its start, last EXTEND, or restart; no
//     non-replayed interactive transaction commits with a snapshot older than
//     MaxSnapshotAge (5 minutes).
package clockcheck

import (
	"maps"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// MaxSnapshotAge is the longest monotonic duration a committed transaction may
// hold its snapshot.
const MaxSnapshotAge = 5 * time.Minute

// maxGainRate bounds how fast the modeled deletion clock D may catch up to W
// per unit of elapsed monotonic time.
const maxGainRate = 25

// TTLDeletion records one verified row or column TTL expiry deadline produced
// by ttlcheck for a committed entry.
type TTLDeletion struct {
	Shard    ids.ShardID
	LSN      logentry.LSN
	Deadline ids.EpochMicros
}

// TxSnapshotBound supplies explicit monotonic snapshot and commit bounds for
// one transaction check in unit tests or callers with direct timing bounds.
type TxSnapshotBound struct {
	OpID            int
	Committed       bool
	SnapshotMaxMono time.Duration
	CommitMinMono   time.Duration
}

// Input holds all observations clockcheck needs to verify stamp/date, bounded
// age deletion, and running-time rules.
type Input struct {
	ShardMap         shardmap.Map
	Layout           sqlmodel.TenantLayout
	CommitsByShard   map[ids.ShardID][]history.Commit
	Ops              []history.Op
	History          []history.Event
	Consumes         []history.ConsumeRecord
	CommitOp         map[checkcore.CommitRef]int
	Lives            []workload.LifeClock
	Events           []workload.EventTiming
	TTLDeletions     []TTLDeletion
	TxSnapshotBounds []TxSnapshotBound
	Findings         *checkcore.Findings
}

// decodedShardEntry pairs a raw commit with its decoded entry and window.
type decodedShardEntry struct {
	shard  ids.ShardID
	commit history.Commit
	entry  logentry.Entry
	win    entryWindow
	opIdx  int // -1 when unattributed
}

// Check runs all three clock rule families over in and returns the collected
// violations (or appends them to in.Findings when non-nil).
func Check(in Input) ([]history.Violation, error) {
	f := in.Findings
	if f == nil {
		f = checkcore.NewFindings(nil, nil)
	}
	sm := in.ShardMap
	if len(sm.Ranges) == 0 {
		sm = shardmap.Default()
	}
	layout := in.Layout
	if layout.Base() == 0 {
		layout = sqlmodel.DefaultTenantLayout()
	}

	m := newClockModel(in.Lives, in.Events)
	shardIDs := slices.Sorted(maps.Keys(in.CommitsByShard))
	decoded := make(map[ids.ShardID][]decodedShardEntry, len(shardIDs))
	entryWin := make(map[checkcore.CommitRef]entryWindow)

	for _, sid := range shardIDs {
		commits := in.CommitsByShard[sid]
		entries := make([]decodedShardEntry, 0, len(commits))
		opIdxs := make([]int, len(commits))
		for i, cm := range commits {
			e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
			if err != nil {
				f.AddViolation("TX-7", "shard %q entry at LSN %d cannot be decoded: %v", sid, cm.LSN, err)
				opIdxs[i] = -1
				continue
			}
			opIdx := -1
			if in.CommitOp != nil {
				if idx, ok := in.CommitOp[checkcore.CommitRef{Shard: sid, LSN: cm.LSN}]; ok && idx >= 0 && idx < len(in.Ops) {
					opIdx = idx
				}
			}
			opIdxs[i] = opIdx
			entries = append(entries, decodedShardEntry{
				shard:  sid,
				commit: cm,
				entry:  e,
				opIdx:  opIdx,
			})
		}
		wins := m.assignWindows(in.Ops, opIdxs, len(commits))
		wIdx := 0
		for i, cm := range commits {
			if wIdx < len(entries) && entries[wIdx].commit.LSN == cm.LSN {
				entries[wIdx].win = wins[i]
				entryWin[checkcore.CommitRef{Shard: sid, LSN: cm.LSN}] = wins[i]
				wIdx++
			}
		}
		decoded[sid] = entries
		checkStampAndDate(m, sid, entries, f)
	}

	del := newDeletionChecker(sm, layout, m, in.Ops, f)
	run := newRunningChecker(m, in.Ops, in.Consumes, f)

	// Process Meta first so global catalog descriptors are known before Data
	// Shards are scanned (Data Shards also update descriptors from CatalogSync).
	if metaEntries, ok := decoded[shardmap.MetaID]; ok {
		for _, de := range metaEntries {
			del.observe(de)
		}
	}
	for _, sid := range shardIDs {
		if sid == shardmap.MetaID {
			continue
		}
		for _, de := range decoded[sid] {
			del.observe(de)
			run.observe(de)
		}
	}
	del.checkNonCommittingSecondRuns()
	if err := del.checkTTLDeletions(in.TTLDeletions, entryWin); err != nil {
		return nil, err
	}
	run.checkSnapshotAges(in.History, in.TxSnapshotBounds)

	return f.Violations(), nil
}
