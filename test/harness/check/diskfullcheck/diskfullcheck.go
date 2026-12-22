// Package diskfullcheck independently validates DISK_FULL outcomes,
// life-scoped DiskSpaceWindow ordering, and exempt/non-exempt admission rules
// over recorded histories and commits.
package diskfullcheck

import (
	"math"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Scene names owned by diskfullcheck so root test/harness/check adds no
// mutable package variables.
const (
	SceneDiskFullRejected        = "disk_full_rejected"
	SceneDiskFullResumed         = "disk_full_resumed"
	SceneDiskFullReclaimAdmitted = "disk_full_reclaim_admitted"
	SceneScheduleBlockedDiskFull = "schedule_blocked_disk_full"
)

// SceneNames lists the DISK_FULL scenes tracked by diskfullcheck.
var SceneNames = []string{
	SceneDiskFullRejected,
	SceneDiskFullResumed,
	SceneDiskFullReclaimAdmitted,
	SceneScheduleBlockedDiskFull,
}

const maxIdempotencyTTLSeconds int64 = 3600

// ValidateWindows verifies that every life-scoped DiskSpaceWindow has valid
// mark dependencies and monotonic dual-coordinate ordering (space_gen and
// history event index At), tolerating frozen or backward server clocks.
func ValidateWindows(windows []history.DiskSpaceWindow, findings *checkcore.Findings) {
	for idx, w := range windows {
		set, hasSet := w.SetMark.Get()
		ack, hasAck := w.AckMark.Get()
		clr, hasClr := w.ClearMark.Get()
		clrAck, hasClrAck := w.ClearAckMark.Get()
		if hasAck && !hasSet {
			findings.AddViolation("OP-2", "disk space window %d has AckMark without SetMark", idx)
		}
		if hasClr && !hasSet {
			findings.AddViolation("OP-2", "disk space window %d has ClearMark without SetMark", idx)
		}
		if hasClrAck && !hasClr {
			findings.AddViolation("OP-2", "disk space window %d has ClearAckMark without ClearMark", idx)
		}
		type namedMark struct {
			name string
			mark history.DiskSpaceMark
		}
		var seq []namedMark
		if hasSet {
			seq = append(seq, namedMark{"SetMark", set})
		}
		if hasAck {
			seq = append(seq, namedMark{"AckMark", ack})
		}
		if hasClr {
			seq = append(seq, namedMark{"ClearMark", clr})
		}
		if hasClrAck {
			seq = append(seq, namedMark{"ClearAckMark", clrAck})
		}
		for i := 1; i < len(seq); i++ {
			prev, cur := seq[i-1], seq[i]
			if cur.mark.SpaceGen < prev.mark.SpaceGen {
				findings.AddViolation("OP-2", "disk space window %d orders %s (space_gen %d) before %s (space_gen %d)", idx, cur.name, cur.mark.SpaceGen, prev.name, prev.mark.SpaceGen)
			}
			if cur.mark.At < prev.mark.At {
				findings.AddViolation("OP-2", "disk space window %d orders %s (at %d) before %s (at %d)", idx, cur.name, cur.mark.At, prev.name, prev.mark.At)
			}
		}
	}
}

// PossiblyFull reports whether [startAt, endAt] overlaps any window from
// SetMark through ClearAckMark (or end of life when ClearAckMark is unset).
func PossiblyFull(windows []history.DiskSpaceWindow, startAt, endAt int) bool {
	if endAt < 0 {
		endAt = math.MaxInt
	}
	for _, w := range windows {
		set, ok := w.SetMark.Get()
		if !ok {
			continue
		}
		hi := math.MaxInt
		if clrAck, ok := w.ClearAckMark.Get(); ok {
			hi = clrAck.At
		}
		if endAt >= set.At && startAt <= hi {
			return true
		}
	}
	return false
}

// DefinitelyFull reports whether [startAt, endAt] lies strictly inside an
// acknowledged DISK_FULL interval [AckMark, ClearMark) (or to end of life when
// ClearMark is unset).
func DefinitelyFull(windows []history.DiskSpaceWindow, startAt, endAt int) bool {
	if endAt < 0 {
		return false
	}
	for _, w := range windows {
		ack, ok := w.AckMark.Get()
		if !ok {
			continue
		}
		if startAt < ack.At {
			continue
		}
		if clr, ok := w.ClearMark.Get(); ok && endAt >= clr.At {
			continue
		}
		return true
	}
	return false
}

// CheckOps validates recorded client operations against life-scoped
// DiskSpaceWindow marks. When opReplayed is non-nil, replayed idempotent
// requests are skipped for DefinitelyFull write rejection checks.
func CheckOps(windows []history.DiskSpaceWindow, ops []history.Op, opReplayed func(int) bool, findings *checkcore.Findings) {
	scenes := checkcore.Scenes{}
	for _, name := range SceneNames {
		scenes[name] = 0
	}
	for _, w := range windows {
		if w.ClearAckMark.IsSome() {
			scenes[SceneDiskFullResumed]++
		}
	}
	for i, op := range ops {
		if op.Request == nil {
			continue
		}
		replayed := opReplayed != nil && opReplayed(i)
		exempt, hasWrite, parseOK := classifyOp(op)
		if op.Outcome == history.Fail && op.Reason == reasons.DiskFull.Reason() {
			scenes[SceneDiskFullRejected]++
			if !PossiblyFull(windows, op.Invoked, op.Ended) {
				findings.AddViolation("OP-2", "operation %d returned DISK_FULL outside any DiskSpaceWindow [%d, %d]", op.ID, op.Invoked, op.Ended)
			}
			if parseOK && exempt {
				findings.AddViolation("OP-2", "exempt operation %d was unexpectedly rejected with DISK_FULL", op.ID)
			}
			continue
		}
		if op.Outcome == history.OK && parseOK && !replayed {
			if !exempt && DefinitelyFull(windows, op.Invoked, op.Ended) {
				findings.AddViolation("OP-2", "non-exempt operation %d succeeded inside acknowledged DiskSpaceWindow [%d, %d]", op.ID, op.Invoked, op.Ended)
			}
			if exempt && hasWrite && PossiblyFull(windows, op.Invoked, op.Ended) {
				scenes[SceneDiskFullReclaimAdmitted]++
			}
		}
	}
	findings.AddScenes(scenes)
}

// CheckCommits verifies that no non-exempt, non-replayed client operation
// strictly inside an acknowledged DiskSpaceWindow committed an entry.
func CheckCommits(windows []history.DiskSpaceWindow, ops []history.Op, commits []history.Commit, opOfCommit func(logentry.LSN) (int, bool), opReplayed func(int) bool, findings *checkcore.Findings) {
	if len(windows) == 0 || opOfCommit == nil {
		return
	}
	for _, cm := range commits {
		idx, ok := opOfCommit(cm.LSN)
		if !ok || idx < 0 || idx >= len(ops) {
			continue
		}
		if opReplayed != nil && opReplayed(idx) {
			continue
		}
		op := ops[idx]
		if op.Request == nil {
			continue
		}
		exempt, _, parseOK := classifyOp(op)
		if !parseOK || exempt {
			continue
		}
		if DefinitelyFull(windows, op.Invoked, op.Ended) {
			findings.AddViolation("OP-2", "committed entry at LSN %d belongs to non-exempt operation %d inside acknowledged DiskSpaceWindow", cm.LSN, op.ID)
		}
	}
}

func classifyOp(op history.Op) (exempt, hasWrite, parseOK bool) {
	type reqMeta struct {
		isQuery  bool
		readOnly bool
		ttlOver  bool
		hasEmits bool
		hasSteps bool
	}
	meta := op.Request.Match(history.RequestBodyCases[reqMeta]{
		Query: func(history.QueryRequest) reqMeta {
			return reqMeta{isQuery: true, readOnly: true}
		},
		ExecuteTx: func(b history.ExecuteTxRequest) reqMeta {
			ttl, hasTTL := b.TTLSeconds.Get()
			return reqMeta{
				readOnly: b.ReadOnly,
				ttlOver:  hasTTL && ttl > maxIdempotencyTTLSeconds,
				hasEmits: len(b.Emits) > 0,
				hasSteps: len(b.Steps) > 0,
			}
		},
		Transaction: func(b history.TransactionRequest) reqMeta {
			ttl, hasTTL := b.TTLSeconds.Get()
			return reqMeta{
				readOnly: b.ReadOnly,
				ttlOver:  hasTTL && ttl > maxIdempotencyTTLSeconds,
				hasSteps: len(b.Steps) > 0,
			}
		},
	})
	if meta.isQuery {
		return true, false, true
	}
	if meta.ttlOver || meta.hasEmits {
		return false, true, true
	}
	if meta.readOnly && !meta.hasSteps {
		return true, false, true
	}
	steps := op.Request.Steps()
	var sawFence, sawPurge, sawUnfence, sawOtherExempt, sawReject, sawCatalogDrop, sawDataWrite bool
	for _, s := range steps {
		parsed, perr := syntax.Parse(s.SQL)
		if perr != nil {
			return false, false, false
		}
		if sawUnfence {
			return false, true, true
		}
		switch parsed.Statement.(type) {
		case *syntax.Query, *syntax.Explain:
			sawOtherExempt = true
		case *syntax.TruncateTable, *syntax.TruncateStream, *syntax.TruncateQueue, *syntax.Cancel, *syntax.Settle:
			sawOtherExempt = true
			sawDataWrite = true
		case *syntax.PurgeTenant:
			sawPurge = true
			sawDataWrite = true
		case *syntax.FenceTenant:
			sawFence = true
			sawDataWrite = true
		case *syntax.UnfenceTenant:
			sawUnfence = true
			sawDataWrite = true
		case *syntax.DropSchema, *syntax.DropType, *syntax.DropTable, *syntax.DropStream, *syntax.DropQueue, *syntax.DropConsumer, *syntax.DropSchedule:
			sawCatalogDrop = true
			sawDataWrite = true
		default:
			sawReject = true
			sawDataWrite = true
		}
	}
	if sawReject {
		return false, sawDataWrite, true
	}
	if sawCatalogDrop {
		// Mixed DDL/data fails at RPC validation; pure DROP catalog tx is exempt.
		return !sawFence && !sawPurge && !sawUnfence && !sawOtherExempt, true, true
	}
	if sawFence {
		return len(steps) == 1 || (sawPurge && !sawOtherExempt), sawDataWrite, true
	}
	return true, sawDataWrite, true
}

// MarkAt constructs a DiskSpaceMark with the given fields.
func MarkAt(at int, serverTime time.Time, spaceGen uint64, stopBytes, availBytes history.DiskBytes) history.DiskSpaceMark {
	return history.DiskSpaceMark{
		At:         at,
		ServerTime: serverTime,
		SpaceGen:   spaceGen,
		StopBytes:  stopBytes,
		AvailBytes: availBytes,
	}
}
