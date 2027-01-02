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
//     leader_time; when Meta commits hold a 0x2d signing key, OK responses from
//     Query, Transaction, and non-catalog ExecuteTx carry a valid signed stamp
//     (matching LeaderTime on uniquely attributed non-replayed commits) and
//     every committed entry has a candidate send that explains it: one with
//     no invalid after_stamp, whose verified after_stamp, if it has one, is
//     before LeaderTime.
//   - Bounded age deletion: every age-based deletion (table TTL via
//     TTLDeletions, Stream max_age, EVENT max_age, DLQ dead_letter_max_age,
//     and idempotency record deletion or second execution)
//     occurs only after its deadline on both W and the largest D allowed by the
//     model (D starts at W when no uptime file exists on boot, persists across
//     clean and killed restarts whenever <data-dir>/uptime exists, and grows by
//     at most 25 * delta_M toward W).
//   - Running time: every delivery ending without a settlement ran for at least
//     its ack_wait on M since its start, last EXTEND, or restart; no
//     non-replayed interactive transaction commits with a snapshot older than
//     MaxSnapshotAge (5 minutes), and no operation returns SNAPSHOT_EXPIRED
//     unless at least MaxSnapshotAge of monotonic time can have elapsed.
package clockcheck

import (
	"maps"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// Scene names recorded by clockcheck when each deletion check evaluates a
// deadline against the bounded deletion clock.
const (
	SceneTTLChecked           = "clockcheck_ttl_checked"
	SceneStreamMaxAgeChecked  = "clockcheck_stream_max_age_checked"
	SceneEventMaxAgeChecked   = "clockcheck_event_max_age_checked"
	SceneDLQAgeChecked        = "clockcheck_dlq_age_checked"
	SceneIdemSecondRunChecked = "clockcheck_idem_second_run_checked"
)

// SceneNames returns a fresh slice of all scene names recorded by clockcheck.
func SceneNames() []string {
	return []string{
		SceneTTLChecked,
		SceneStreamMaxAgeChecked,
		SceneEventMaxAgeChecked,
		SceneDLQAgeChecked,
		SceneIdemSecondRunChecked,
	}
}

// CompletionSceneNames returns the clockcheck scenes required in every
// completion run. SceneIdemSecondRunChecked fires only when a non-committing
// second run overlaps an active idempotency epoch, which does not occur in a
// healthy load.
func CompletionSceneNames() []string {
	return []string{
		SceneTTLChecked,
		SceneStreamMaxAgeChecked,
		SceneEventMaxAgeChecked,
		SceneDLQAgeChecked,
	}
}

// MaxSnapshotAge is the longest monotonic duration a committed transaction may
// hold its snapshot.
const MaxSnapshotAge = 5 * time.Minute

// maxGainRate bounds how fast the modeled deletion clock D may catch up to W
// per unit of elapsed monotonic time.
const maxGainRate = 25

// uptimeSaveInterval mirrors the node's periodic uptime save cadence so
// unsampled monotonic time between saves cannot exceed SaveInterval (plus any
// un-flushed ClockAdvance).
const uptimeSaveInterval = time.Minute

// TTLDeletion records one verified row TTL expiry deadline produced
// by ttlcheck for a committed entry.
type TTLDeletion struct {
	Shard    ids.ShardID
	LSN      logentry.LSN
	Deadline ids.EpochMicros
}

// Input holds all observations clockcheck needs to verify stamp/date, bounded
// age deletion, and running-time rules.
type Input struct {
	ShardMap       shardmap.Map
	Layout         sqlmodel.TenantLayout
	CommitsByShard map[ids.ShardID][]history.Commit
	Ops            []history.Op
	History        []history.Event
	Consumes       []history.ConsumeRecord
	// CommitOps returns the indices in Ops of the sends that may have produced
	// the commit at lsn of shard, and false when no send is attributed to it.
	// It returns no Fail or replayed send. A nil CommitOps attributes no
	// commit.
	CommitOps    func(shard ids.ShardID, lsn logentry.LSN) ([]int, bool)
	Lives        []workload.LifeClock
	Events       []workload.EventTiming
	TTLDeletions []TTLDeletion
	Findings     *checkcore.Findings
}

// decodedShardEntry pairs a raw commit with its decoded entry and window.
type decodedShardEntry struct {
	shard   ids.ShardID
	commit  history.Commit
	entry   logentry.Entry
	win     entryWindow
	opCands []int
}

// MaxOpElapsedMono returns the largest monotonic duration that can have elapsed
// during op given the recorded life clocks and event timings.
func MaxOpElapsedMono(lives []workload.LifeClock, events []workload.EventTiming, op history.Op) (time.Duration, bool) {
	return newClockModel(lives, events).maxOpElapsedMono(op)
}

// CanSnapshotExpire reports whether recorded clock timelines allow at least
// MaxSnapshotAge of monotonic time to elapse during op.
func CanSnapshotExpire(lives []workload.LifeClock, events []workload.EventTiming, op history.Op) bool {
	maxAge, ok := MaxOpElapsedMono(lives, events, op)
	return ok && maxAge >= MaxSnapshotAge
}

// CanSnapshotExpireRecorded is CanSnapshotExpire for a request of the life
// life that the history does not hold: the history had sent events when the
// request was sent, and recorded events when its answer was recorded.
func CanSnapshotExpireRecorded(lives []workload.LifeClock, events []workload.EventTiming, life, sent, recorded int) bool {
	// The last event before the send bounds its start, and the first event
	// after the record bounds its end.
	maxAge, ok := newClockModel(lives, events).maxElapsedBetween(life, sent-1, opt.Some(recorded))
	return ok && maxAge >= MaxSnapshotAge
}

// Check runs all three clock rule families over in and returns the collected
// violations (or appends them to in.Findings when non-nil).
func Check(in Input) ([]history.Violation, error) {
	return checkWithVerifier(in, stamp.Identity.Verify)
}

func checkWithVerifier(in Input, verify stampVerifier) ([]history.Violation, error) {
	f := in.Findings
	if f == nil {
		f = checkcore.NewFindings(nil, nil)
	}
	f.EnsureScenes(SceneNames()...)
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
		opCands := make([][]int, len(commits))
		lsns := make([]logentry.LSN, len(commits))
		for i, cm := range commits {
			lsns[i] = cm.LSN
			e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
			if err != nil {
				f.AddViolation("TX-7", "shard %q entry at LSN %d cannot be decoded: %v", sid, cm.LSN, err)
				continue
			}
			var cands []int
			if in.CommitOps != nil {
				if sends, ok := in.CommitOps(sid, cm.LSN); ok {
					cands = sends
				}
			}
			opCands[i] = cands
			entries = append(entries, decodedShardEntry{
				shard:   sid,
				commit:  cm,
				entry:   e,
				opCands: cands,
			})
		}
		wins := m.assignWindows(sid, in.Ops, opCands, lsns, len(commits))
		wIdx := 0
		for i, cm := range commits {
			if wIdx < len(entries) && entries[wIdx].commit.LSN == cm.LSN {
				entries[wIdx].win = wins[i]
				entryWin[checkcore.CommitRef{Shard: sid, LSN: cm.LSN}] = wins[i]
				wIdx++
			}
		}
		decoded[sid] = entries
		checkStampAndDate(m, sid, entries, in.Ops, f)
	}
	if metaIdent, ok := extractMetaIdentity(decoded[shardmap.MetaID], f).Get(); ok {
		checkSignedStamps(shardIDs, decoded, in.Ops, metaIdent, verify, f)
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
	run.checkSnapshotAges(in.History)

	return f.Violations(), nil
}
