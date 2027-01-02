// Package quiescecheck verifies OP-4 over committed entries: while a shard's
// applied control_state has background_paused set, no autonomous entry
// (ScheduleFire, ConsumerDeliver, ConsumerExpire, StreamPromote, StreamExpire,
// OutboxDeliver, or TableTTLChunk) commits, while client operations, catalog
// sync, physical retirement, and valid settlements or extensions on INFLIGHT
// deliveries keep working.
package quiescecheck

import (
	"bytes"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// Scene names owned by quiescecheck so root test/harness/check adds no mutable
// package variables.
const (
	SceneBackgroundPaused     = "background_paused"
	SceneBackgroundResumed    = "background_resumed"
	SceneBackgroundQuiesceCLI = "background_quiesce_flag"
	SceneJobPauseChecked      = "job_pause_quiesce_checked"
)

// SceneNames lists the OP-4 background pause/resume scenes required by the
// quiesce fault suite. SceneJobPauseChecked is recorded whenever an active job
// is checked across PAUSE BACKGROUND.
var SceneNames = []string{
	SceneBackgroundPaused,
	SceneBackgroundResumed,
	SceneBackgroundQuiesceCLI,
}

// EntryOrigin classifies who initiated a committed WAL entry for OP-4 checks.
type EntryOrigin uint8

const (
	// OriginAutonomous marks an autonomous background entry (Deliver, Expire,
	// ScheduleFire, OutboxDeliver, TableTTLChunk, JobStageAdvance,
	// JobBackfillChunk, JobProgressCleanup, JobRetentionGC, or PAUSE BACKGROUND
	// control write).
	OriginAutonomous EntryOrigin = iota
	// OriginClient marks a client-initiated batch, StartJob, ControlJob, or
	// DROP CASCADE entry.
	OriginClient
	// OriginCatalogSync marks a Data Shard catalog-sync entry.
	OriginCatalogSync
	// OriginPreStartFixup marks a restore/clone pre-start fixup entry that is
	// permitted to flip RUNNING 0x06 records to PAUSED alongside control_state.
	OriginPreStartFixup
)

type receiptKey struct {
	eventID [16]byte
	token   uint64
}

type evConsumerKey struct {
	consumer ids.ObjectID
	eventID  [16]byte
}

type settleEntry struct {
	action string
	used   bool
}

// Checker tracks per-shard background_paused state, schedule firing state, and
// delivery/settlement identities across committed entries to detect autonomous
// OP-4 violations.
type Checker struct {
	paused         map[ids.ShardID]bool
	prevDelivering map[receiptKey]bool
	activeToken    map[evConsumerKey]uint64
	lastSched      map[ids.ObjectID]streamkey.ScheduleState
	lastJobs       map[ids.JobID]jobfmt.JobRecord
	lastTables     map[ids.ObjectID]*catalog.Table
	settles        map[receiptKey][]*settleEntry
	clientPauseBG  int
}

// NewChecker creates a Checker seeded with non-failed lone settlements and
// PAUSE BACKGROUND control RPCs recorded in consumes so valid settlements
// during background pause are attributed accurately without masking autonomous
// OP-4 violations, and --quiesce boot persistence is distinguished from client
// PAUSE BACKGROUND RPCs.
func NewChecker(consumes []history.ConsumeRecord) *Checker {
	settles := map[receiptKey][]*settleEntry{}
	pauseBG := 0
	for _, rc := range consumes {
		switch {
		case rc.Kind == history.ConsumeSettle && rc.Settle != nil:
			if rc.Settle.Outcome == history.Fail {
				continue
			}
			unknown := rc.Settle.Outcome == history.Unknown
			for j, a := range rc.Settle.Actions {
				if !unknown && (j >= len(rc.Settle.Reasons) || rc.Settle.Reasons[j] != "") {
					continue
				}
				r, err := streamkey.DecodeReceipt(a.Receipt)
				if err != nil || r.Kind != streamkey.ReceiptDelivery {
					continue
				}
				rk := receiptKey{eventID: r.EventID, token: r.Token.Raw()}
				settles[rk] = append(settles[rk], &settleEntry{action: a.Action})
			}
		case rc.Kind == history.ConsumeControl && rc.Control != nil:
			if rc.Control.Action == "PAUSE" && rc.Control.Kind == workload.KindBackground &&
				((rc.Control.Outcome == history.OK && rc.Control.Changed) || rc.Control.Outcome == history.Unknown) {
				pauseBG++
			}
		}
	}
	return &Checker{
		paused:         map[ids.ShardID]bool{},
		prevDelivering: map[receiptKey]bool{},
		activeToken:    map[evConsumerKey]uint64{},
		lastSched:      map[ids.ObjectID]streamkey.ScheduleState{},
		lastJobs:       map[ids.JobID]jobfmt.JobRecord{},
		lastTables:     map[ids.ObjectID]*catalog.Table{},
		settles:        settles,
		clientPauseBG:  pauseBG,
	}
}

func (c *Checker) consumeSettle(rk receiptKey, allowed ...string) bool {
	for _, s := range c.settles[rk] {
		if !s.used && slices.Contains(allowed, s.action) {
			s.used = true
			return true
		}
	}
	return false
}

// ChangesControlState reports whether e writes or deletes the control_state key.
func ChangesControlState(e logentry.Entry) bool {
	for _, m := range e.Mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			if bytes.Equal(m.Key, keyspace.ControlStateKey()) {
				return true
			}
		case logentry.TableDelete:
			if bytes.Equal(m.Key, keyspace.ControlStateKey()) {
				return true
			}
		}
	}
	return false
}

// isTickLeftUpdate reports whether a ScheduleState put only cleared the last
// automatic tick marker without advancing scheduling or skip counters.
func isTickLeftUpdate(prev streamkey.ScheduleState, hasPrev bool, next streamkey.ScheduleState) bool {
	if next.HasLastAutoTick {
		return false
	}
	if hasPrev {
		return next.HasLastScheduled == prev.HasLastScheduled &&
			next.LastScheduledMicros == prev.LastScheduledMicros &&
			next.SkippedMissedCount == prev.SkippedMissedCount &&
			next.SkippedStillRunningCount == prev.SkippedStillRunningCount &&
			next.LastSkipReason == prev.LastSkipReason &&
			next.BlockedReason == prev.BlockedReason
	}
	return !next.HasLastScheduled && next.SkippedMissedCount == 0 && next.SkippedStillRunningCount == 0
}

// Apply inspects one committed entry on shard under origin.
func (c *Checker) Apply(findings *checkcore.Findings, shard ids.ShardID, lsn logentry.LSN, e logentry.Entry, origin EntryOrigin) error {
	clientOp := origin == OriginClient
	isSync := origin == OriginCatalogSync
	preStartFixup := origin == OriginPreStartFixup
	prevPaused := c.paused[shard]
	nextPaused := prevPaused
	hasControl := false
	for _, m := range e.Mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			if bytes.Equal(m.Key, keyspace.ControlStateKey()) {
				st, err := catalog.DecodeControlState(m.Value)
				if err != nil {
					return err
				}
				nextPaused, hasControl = st.BackgroundPaused, true
			}
		case logentry.TableDelete:
			if bytes.Equal(m.Key, keyspace.ControlStateKey()) {
				nextPaused, hasControl = false, true
			}
		}
	}
	if hasControl {
		switch {
		case !prevPaused && nextPaused:
			if findings != nil {
				findings.RecordScene(SceneBackgroundPaused, 1)
			}
			if !clientOp && shard == shardmap.MetaID {
				if c.clientPauseBG > 0 {
					c.clientPauseBG--
				} else if findings != nil {
					findings.RecordScene(SceneBackgroundQuiesceCLI, 1)
				}
			}
		case prevPaused && !nextPaused:
			if findings != nil {
				findings.RecordScene(SceneBackgroundResumed, 1)
			}
		}
	}
	c.paused[shard] = nextPaused

	// Track job (0x06), job_progress (0x27), and PendingDDL (0x08) mutations.
	jobPuts := map[ids.JobID]jobfmt.JobRecord{}
	var jobDels []ids.JobID
	tablePuts := map[ids.ObjectID]*catalog.Table{}
	var jobChunkPut bool
	var jobProgressDel bool
	for _, m := range e.Mutations {
		switch mm := m.(type) {
		case logentry.TablePut:
			switch {
			case bytes.HasPrefix(mm.Key, keys.Job.Tag()):
				if jid, derr := keyspace.DecodeJobKey(mm.Key); derr == nil {
					if rec, rerr := jobfmt.DecodeJobRecord(mm.Value); rerr == nil {
						jobPuts[jid] = rec
					}
				}
			case bytes.HasPrefix(mm.Key, keys.JobProgress.Tag()):
				jobChunkPut = true
			case bytes.HasPrefix(mm.Key, keys.Descriptor.Tag()):
				if oid, derr := catalog.DecodeDescriptorKey(mm.Key); derr == nil {
					if desc, rerr := catalog.DecodeDescriptor(oid, mm.Value); rerr == nil {
						if tbl, ok := desc.(*catalog.Table); ok {
							tablePuts[oid] = tbl
						}
					}
				}
			}
		case logentry.TableDelete:
			switch {
			case bytes.HasPrefix(mm.Key, keys.Job.Tag()):
				if jid, derr := keyspace.DecodeJobKey(mm.Key); derr == nil {
					delete(jobPuts, jid)
					jobDels = append(jobDels, jid)
				}
			case bytes.HasPrefix(mm.Key, keys.JobProgress.Tag()):
				jobProgressDel = true
			}
		}
	}
	enteringPause := hasControl && !prevPaused && nextPaused
	sortedJobPuts := slices.SortedFunc(maps.Keys(jobPuts), func(a, b ids.JobID) int { return a.Compare(b) })
	sortedTablePuts := slices.Sorted(maps.Keys(tablePuts))
	if origin == OriginAutonomous && (enteringPause || nextPaused) {
		if findings != nil {
			for _, jid := range sortedJobPuts {
				next := jobPuts[jid]
				prev, hadPrev := c.lastJobs[jid]
				if hadPrev && prev.State() == jobfmt.JobStateRunning && next.State() == jobfmt.JobStatePaused {
					findings.AddViolation("OP-4", "shard %s LSN %d flipped RUNNING job %s to PAUSED on PAUSE BACKGROUND", shard, lsn, jid)
					continue
				}
				if nextPaused && (!hadPrev || next.State() != prev.State() || next.ProcessedRows > prev.ProcessedRows) {
					findings.AddViolation("OP-4", "shard %s LSN %d committed JobStageAdvance for job %s while background_paused is true", shard, lsn, jid)
				}
			}
			if nextPaused {
				if jobChunkPut {
					findings.AddViolation("OP-4", "shard %s LSN %d committed JobBackfillChunk while background_paused is true", shard, lsn)
				}
				if jobProgressDel {
					findings.AddViolation("OP-4", "shard %s LSN %d committed JobProgressCleanup while background_paused is true", shard, lsn)
				}
				if len(jobDels) > 0 {
					findings.AddViolation("OP-4", "shard %s LSN %d committed JobRetentionGC while background_paused is true", shard, lsn)
				}
				for _, oid := range sortedTablePuts {
					if pendingDDLChanged(c.lastTables[oid], tablePuts[oid]) {
						findings.AddViolation("OP-4", "shard %s LSN %d committed JobStageAdvance on table %d while background_paused is true", shard, lsn, oid)
					}
				}
			}
		}
	}
	if enteringPause && !preStartFixup && findings != nil {
		for _, jid := range slices.SortedFunc(maps.Keys(c.lastJobs), func(a, b ids.JobID) int { return a.Compare(b) }) {
			if c.lastJobs[jid].State() != jobfmt.JobStateRunning {
				continue
			}
			if next, updated := jobPuts[jid]; !updated || next.State() == jobfmt.JobStateRunning {
				findings.RecordScene(SceneJobPauseChecked, 1)
				break
			}
		}
	}
	defer func() {
		for _, jid := range jobDels {
			delete(c.lastJobs, jid)
		}
		for _, jid := range sortedJobPuts {
			c.lastJobs[jid] = jobPuts[jid]
		}
		for _, oid := range sortedTablePuts {
			c.lastTables[oid] = tablePuts[oid]
		}
	}()

	type schedPutRec struct {
		id    ids.ObjectID
		state streamkey.ScheduleState
		valid bool
	}
	type infPutRec struct {
		key evConsumerKey
		inf consumerkey.ConsumerInflight
	}

	var (
		newDeliveries []receiptKey
		newTokens     []struct {
			k   evConsumerKey
			tok uint64
		}
		schedPuts         []schedPutRec
		schedDels         []ids.ObjectID
		infPuts           []infPutRec
		infDels           []evConsumerKey
		dlqPuts           []evConsumerKey
		dlqDels           []evConsumerKey
		schedTickAppended bool
		outboxDeliver     bool
		schedDel          bool
		visPut            bool
		visDel            bool
		eventDel          bool
		pendPut           bool
		pendDel           bool
	)

	checkAuto := nextPaused && !clientOp && !isSync

	for _, m := range e.Mutations {
		switch m := m.(type) {
		case logentry.StreamAppend:
			if !checkAuto {
				continue
			}
			for _, raw := range m.Events {
				ev, err := logentry.DecodeStreamEvent(raw)
				if err != nil {
					return err
				}
				if ev.HasTick && ev.Trigger == logentry.TickCron {
					schedTickAppended = true
					break
				}
			}
		case logentry.TablePut:
			switch {
			case bytes.HasPrefix(m.Key, keys.ScheduleState.Tag()):
				id, err := streamkey.DecodeScheduleStateKey(m.Key)
				if err != nil {
					continue
				}
				st, derr := streamkey.DecodeScheduleState(m.Value)
				schedPuts = append(schedPuts, schedPutRec{id: id, state: st, valid: derr == nil})
			case bytes.HasPrefix(m.Key, keys.InboxDedup.Tag()):
				if checkAuto {
					if dk, err := outboxkey.DecodeInboxDedupKey(m.Key); err == nil && !dk.Cutoff {
						outboxDeliver = true
					}
				}
			case bytes.HasPrefix(m.Key, keys.EventEntry.Tag()):
				if !checkAuto {
					continue
				}
				if _, _, _, err := eventkey.DecodeEventBySeqKey(m.Key); err == nil {
					eventDel = true
				} else if _, _, _, _, err := eventkey.DecodeEventByEmittedAtKey(m.Key); err == nil {
					eventDel = true
				}
			case bytes.HasPrefix(m.Key, keys.StreamEvent.Tag()):
				if checkAuto {
					if _, _, _, err := streamkey.DecodeStreamBySeqKey(m.Key); err == nil {
						visPut = true
					}
				}
			case bytes.HasPrefix(m.Key, keys.ConsumerState.Tag()):
				if cid, _, _, evID, err := consumerkey.DecodeConsumerInflightKey(m.Key); err == nil {
					inf, derr := consumerkey.DecodeConsumerInflight(m.Value)
					if derr != nil {
						continue
					}
					k := evConsumerKey{consumer: cid, eventID: evID}
					if inf.Delivering() {
						newDeliveries = append(newDeliveries, receiptKey{eventID: evID, token: inf.Token})
						newTokens = append(newTokens, struct {
							k   evConsumerKey
							tok uint64
						}{k: k, tok: inf.Token})
					}
					if checkAuto {
						infPuts = append(infPuts, infPutRec{key: k, inf: inf})
					}
					continue
				}
				if !checkAuto {
					continue
				}
				if cid, _, _, evID, err := consumerkey.DecodeConsumerDLQKey(m.Key); err == nil {
					dlqPuts = append(dlqPuts, evConsumerKey{consumer: cid, eventID: evID})
					continue
				}
				if _, _, _, _, _, err := consumerkey.DecodeConsumerPendingKey(m.Key); err == nil {
					pendPut = true
				}
			}
		case logentry.TableDelete:
			switch {
			case bytes.HasPrefix(m.Key, keys.ScheduleState.Tag()):
				if id, err := streamkey.DecodeScheduleStateKey(m.Key); err == nil {
					schedDels = append(schedDels, id)
				}
			case bytes.HasPrefix(m.Key, keys.EventEntry.Tag()):
				if !checkAuto {
					continue
				}
				if _, _, _, err := eventkey.DecodeEventBySeqKey(m.Key); err == nil {
					eventDel = true
				} else if _, _, _, _, err := eventkey.DecodeEventByEmittedAtKey(m.Key); err == nil {
					eventDel = true
				}
			case bytes.HasPrefix(m.Key, keys.StreamEvent.Tag()):
				if !checkAuto {
					continue
				}
				if _, _, _, err := streamkey.DecodeStreamSchedByIDKey(m.Key); err == nil {
					schedDel = true
				} else if _, _, _, err := streamkey.DecodeStreamBySeqKey(m.Key); err == nil {
					visDel = true
				} else if _, _, _, _, _, err := streamkey.DecodeStreamByVisibleAtKey(m.Key); err == nil {
					visDel = true
				}
			case bytes.HasPrefix(m.Key, keys.ConsumerState.Tag()):
				if !checkAuto {
					continue
				}
				if cid, _, _, evID, err := consumerkey.DecodeConsumerInflightKey(m.Key); err == nil {
					infDels = append(infDels, evConsumerKey{consumer: cid, eventID: evID})
				} else if cid, _, _, evID, err := consumerkey.DecodeConsumerDLQKey(m.Key); err == nil {
					dlqDels = append(dlqDels, evConsumerKey{consumer: cid, eventID: evID})
				} else if _, _, _, _, _, err := consumerkey.DecodeConsumerPendingKey(m.Key); err == nil {
					pendDel = true
				}
			}
		}
	}

	if checkAuto && e.TTLOrigin && findings != nil {
		findings.AddViolation("OP-4", "shard %s LSN %d committed TableTTLChunk while background_paused is true", shard, lsn)
	}

	if checkAuto {
		infPutKeys := make(map[evConsumerKey]bool, len(infPuts))
		dlqPutKeys := make(map[evConsumerKey]bool, len(dlqPuts))
		hasDLQDelForConsumer := make(map[ids.ObjectID]bool, len(dlqDels))
		for _, ip := range infPuts {
			infPutKeys[ip.key] = true
		}
		for _, dk := range dlqPuts {
			dlqPutKeys[dk] = true
		}
		for _, dk := range dlqDels {
			hasDLQDelForConsumer[dk.consumer] = true
		}

		var (
			delivered         bool
			expired           bool
			dlqMovedConsumers = map[ids.ObjectID]bool{}
			settledConsumers  = map[ids.ObjectID]bool{}
		)

		for _, ip := range infPuts {
			rk := receiptKey{eventID: ip.key.eventID, token: ip.inf.Token}
			switch {
			case ip.inf.Delivering():
				if !c.prevDelivering[rk] || !c.consumeSettle(rk, history.SettleExtend) {
					delivered = true
				}
			case ip.inf.State == consumerkey.StateRetryWaiting:
				if !c.consumeSettle(rk, history.SettleNak) {
					expired = true
				}
			case ip.inf.State == consumerkey.StateDeferred:
				if !c.consumeSettle(rk, history.SettleDefer) {
					expired = true
				}
			}
		}

		for _, dk := range dlqPuts {
			rk := receiptKey{eventID: dk.eventID, token: c.activeToken[dk]}
			if c.consumeSettle(rk, history.SettleTerm, history.SettleNak, history.SettleDefer) {
				dlqMovedConsumers[dk.consumer] = true
				settledConsumers[dk.consumer] = true
			} else {
				expired = true
			}
		}

		for _, ik := range infDels {
			if infPutKeys[ik] || dlqPutKeys[ik] {
				continue
			}
			rk := receiptKey{eventID: ik.eventID, token: c.activeToken[ik]}
			switch {
			case c.consumeSettle(rk, history.SettleAck):
				settledConsumers[ik.consumer] = true
			case hasDLQDelForConsumer[ik.consumer] && c.consumeSettle(rk, history.SettleTerm, history.SettleNak, history.SettleDefer):
				dlqMovedConsumers[ik.consumer] = true
				settledConsumers[ik.consumer] = true
			}
		}

		for _, dk := range dlqDels {
			if !dlqMovedConsumers[dk.consumer] {
				expired = true
			}
		}

		schedFire := schedTickAppended || len(schedDels) > 0
		for _, sp := range schedPuts {
			prev, hasPrev := c.lastSched[sp.id]
			if settledConsumers[sp.id] && sp.valid && isTickLeftUpdate(prev, hasPrev, sp.state) {
				continue
			}
			schedFire = true
		}

		if findings != nil {
			if schedFire {
				findings.AddViolation("OP-4", "shard %s LSN %d committed ScheduleFire while background_paused is true", shard, lsn)
			}
			if outboxDeliver {
				findings.AddViolation("OP-4", "shard %s LSN %d committed OutboxDeliver while background_paused is true", shard, lsn)
			}
			if delivered {
				findings.AddViolation("OP-4", "shard %s LSN %d committed ConsumerDeliver while background_paused is true", shard, lsn)
			}
			if expired {
				findings.AddViolation("OP-4", "shard %s LSN %d committed ConsumerExpire while background_paused is true", shard, lsn)
			}
			if schedDel && (visPut || pendPut) {
				findings.AddViolation("OP-4", "shard %s LSN %d committed StreamPromote while background_paused is true", shard, lsn)
			}
			if visDel || (pendDel && !delivered) {
				findings.AddViolation("OP-4", "shard %s LSN %d committed StreamExpire while background_paused is true", shard, lsn)
			}
			if eventDel {
				findings.AddViolation("OP-4", "shard %s LSN %d committed EventExpire while background_paused is true", shard, lsn)
			}
		}
	}

	for _, rk := range newDeliveries {
		c.prevDelivering[rk] = true
	}
	for _, nt := range newTokens {
		c.activeToken[nt.k] = nt.tok
	}
	for _, sp := range schedPuts {
		if sp.valid {
			c.lastSched[sp.id] = sp.state
		}
	}
	for _, id := range schedDels {
		delete(c.lastSched, id)
	}
	return nil
}

func pendingDDLChanged(prev, next *catalog.Table) bool {
	if prev == nil {
		return next != nil && len(next.PendingDDL) > 0
	}
	if len(prev.PendingDDL) != len(next.PendingDDL) {
		return true
	}
	for _, np := range next.PendingDDL {
		nh := np.DDLHeader()
		ph, ok := prev.PendingHeader(nh.JobID)
		if !ok || ph != nh {
			return true
		}
	}
	return false
}
