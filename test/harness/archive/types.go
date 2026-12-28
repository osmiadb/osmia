// Package archive independently reads and validates the backup destination
// format for harness checks and scenes.
//
// Invariants:
//   - archive imports only internal/format/..., internal/opt, and (in tests)
//     internal/testkit/leakcheck. It never imports internal/backup or any
//     server package, and decodes WAL frames with its own decoder.
//   - log/00000000000000000001 is read first and fixes DestinationID from item
//     1's ID. Only later log items whose parsed LogItemKey carries that
//     DestinationID and histories under h/<DestinationID>/ belonging to the
//     active lineage from the latest StartItem are read. Foreign-DestinationID
//     objects under log/ or h/ are placed in Unused with no finding. Commits
//     before Floor.Closed are never read even when their objects exist.
//     Non-lineage histories, losing drafts sharing a log index, truncated
//     parent tails, and unreferenced objects are returned in Unused.
//   - Any open commit WAL object key, open commit manifest key, or manifest
//     base file key whose DestinationID differs from the log's DestinationID
//     produces a finding and leaves the foreign object in Unused.
//   - Time-to-commit lookup scans each open commit of the history segment in
//     order (never binary search), clamping T to min(T, cut.ToTime) when
//     crossing a takeover boundary into an open parent segment.
//   - Base state tracking follows each open commit from the first open commit
//     of its history segment and verifies every BasesAt matches that state.
//   - Restorability counts contiguous WAL frames per shard from open commits
//     of the same history segment at or before the commit place. A product
//     mark of Restorable=false when computed restorable is accepted; the
//     opposite (Restorable=true when not restorable) is a finding.
//   - Envelope CRC-32C, object-name SHA-256 prefixes, commit ID chains across
//     all open commits, cut commit IDs, manifest metadata and SHA-256/CRC-32C/
//     size fields for every base file are verified independently.
//   - Floor.OldestTime is verified independently with the reader's own search:
//     one nanosecond after the preceding open commit's cut (finding if both
//     share the same cut), the commit's cut when it is seq 1 with an open
//     parent, the latest base cut time when it is seq 1 with no open parent
//     (finding if it has no bases), or strictly above the latest base cut time
//     and at most the commit's effective cut time when its predecessor is closed. Any
//     mismatch against Floor.OldestTime is a finding, and lookups use the
//     reader's computed value whenever the predecessor is open or seq is 1.
package archive

import (
	"bytes"
	"slices"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// FindingKind classifies an integrity or contract violation detected while
// reading a backup destination.
type FindingKind string

const (
	// FindingInvalidLog reports a missing, gapped, malformed, or inconsistent
	// destination log item or history chain.
	FindingInvalidLog FindingKind = "invalid_log"
	// FindingOldestTimeMismatch reports a log Floor.OldestTime that differs
	// from the first time the reader's search maps to Floor.Oldest.
	FindingOldestTimeMismatch FindingKind = "oldest_time_mismatch"
	// FindingEnvelope reports a malformed envelope header, payload CRC-32C
	// mismatch, or mixed database ID across objects.
	FindingEnvelope FindingKind = "envelope"
	// FindingMissingObject reports a referenced commit, WAL object, manifest,
	// or base file missing from the destination object map.
	FindingMissingObject FindingKind = "missing_object"
	// FindingHashMismatch reports a content digest or CRC-32C mismatch against
	// an object name hash prefix or manifest digest/CRC field.
	FindingHashMismatch FindingKind = "hash_mismatch"
	// FindingInvalidCommit reports a malformed commit object, gap, wrong
	// place, time regression, or invalid WAL/base reference.
	FindingInvalidCommit FindingKind = "invalid_commit"
	// FindingCommitIDChain reports a broken PreviousCommitID link between
	// consecutive open commits.
	FindingCommitIDChain FindingKind = "commit_id_chain"
	// FindingCutMismatch reports an ancestor cut commit whose computed ID
	// differs from Cut.CommitID.
	FindingCutMismatch FindingKind = "cut_mismatch"
	// FindingClosedBaseRef reports a selectable commit whose BasesAt or
	// ShardBase.WalFrom points before Floor.Closed.
	FindingClosedBaseRef FindingKind = "closed_base_ref"
	// FindingBasesMismatch reports a BasesAt reference that disagrees with the
	// base state tracked sequentially from the first open commit.
	FindingBasesMismatch FindingKind = "bases_mismatch"
	// FindingBaseAfterCut reports a commit naming a base whose CutTime is
	// after the commit's own CutTime.
	FindingBaseAfterCut FindingKind = "base_after_cut"
	// FindingInvalidWAL reports malformed WAL frames, LSN bounds/contiguity
	// errors, wrong WAL object identity, or frame times past the commit cut.
	FindingInvalidWAL FindingKind = "invalid_wal"
	// FindingDuplicateLSN reports two WAL frames in the same history for the
	// same shard and LSN with different metadata or entry bytes.
	FindingDuplicateLSN FindingKind = "duplicate_lsn"
	// FindingInvalidManifest reports a malformed manifest object, invalid
	// manifest key, or metadata mismatch against ShardBase.
	FindingInvalidManifest FindingKind = "invalid_manifest"
	// FindingBaseFile reports a missing BaseFile.Object key, invalid file key,
	// or payload size mismatch against BaseFile.Size.
	FindingBaseFile FindingKind = "base_file"
	// FindingFalseRestorable reports a commit marked Restorable=true that the
	// reader determines cannot be restored.
	FindingFalseRestorable FindingKind = "false_restorable"
)

// Finding describes one violation found in a backup destination.
type Finding struct {
	Kind    FindingKind
	Object  string
	Message string
}

// String formats f as a concise diagnostic line.
func (f Finding) String() string {
	if f.Object == "" {
		return string(f.Kind) + ": " + f.Message
	}
	return string(f.Kind) + " (" + f.Object + "): " + f.Message
}

// HistoryInfo describes one history started by a StartItem in the log.
type HistoryInfo struct {
	Ref       backupfmt.HistoryRef
	Identity  ids.DatabaseHistory
	Cut       opt.Val[backupfmt.Cut]
	InLineage bool
}

// WALFrame holds one decoded and verified WAL backup frame.
type WALFrame struct {
	Offset int
	Meta   backupfmt.WalEntryMeta
	Entry  []byte
}

// CommitFrame pairs a decoded WAL frame with its shard ID.
type CommitFrame struct {
	ShardID ids.ShardID
	Frame   WALFrame
}

// CommitInfo holds one open commit on the active lineage along with the
// reader's independent restorability verdict and decoded WAL frames.
type CommitInfo struct {
	History            backupfmt.HistoryRef
	Key                string
	ID                 backupfmt.CommitID
	Commit             backupfmt.Commit
	Selectable         bool
	MarkedRestorable   bool
	ComputedRestorable bool
	EffectiveCutTime   backupfmt.UnixNanos
	Frames             []CommitFrame
}

// SnapshotFile pairs a BaseManifest file descriptor with its verified bytes.
type SnapshotFile struct {
	Meta backupfmt.BaseFile
	Data []byte
}

// ShardSnapshot holds the base checkpoint, manifest, verified files, and WAL
// frames up to the effective time for one shard.
type ShardSnapshot struct {
	ShardID  ids.ShardID
	Base     backupfmt.ShardBase
	Manifest backupfmt.BaseManifest
	Files    []SnapshotFile
	WAL      []WALFrame
}

// TimeGap represents a non-restorable time interval (After, Through] between
// restorable parts of a destination.
type TimeGap struct {
	After   backupfmt.UnixNanos
	Through backupfmt.UnixNanos
}

// RestorableRange summarizes the restorable timeline of a destination.
type RestorableRange struct {
	First backupfmt.UnixNanos
	Last  backupfmt.UnixNanos
	Gaps  []TimeGap
}

// OutsideReason explains why a requested time falls outside the destination.
type OutsideReason string

const (
	// OutsideBeforeOldest indicates the requested time precedes the oldest
	// selectable commit or crosses into a closed parent cut.
	OutsideBeforeOldest OutsideReason = "before_oldest"
	// OutsideAfterLast indicates the requested time follows the last open
	// commit's cut time.
	OutsideAfterLast OutsideReason = "after_last"
)

// LookupResult is the sealed outcome of At or Latest: Snapshot,
// OutsideRetention, NotRestorable, or NoRestorable.
type LookupResult interface {
	isLookupResult()
}

// Snapshot holds the resolved commit and per-shard bases/WAL for a query.
type Snapshot struct {
	RequestedTime opt.Val[backupfmt.UnixNanos]
	EffectiveTime backupfmt.UnixNanos
	Commit        CommitInfo
	Shards        []ShardSnapshot
}

// OutsideRetention reports that the requested time falls outside the
// retained window without indicating destination corruption.
type OutsideRetention struct {
	Time   backupfmt.UnixNanos
	Reason OutsideReason
}

// NotRestorable reports that the requested time maps to a commit that cannot
// be restored.
type NotRestorable struct {
	Time   backupfmt.UnixNanos
	Commit CommitInfo
	Reason string
}

// NoRestorable reports that the destination currently holds no restorable
// commit.
type NoRestorable struct{}

func (Snapshot) isLookupResult()         {}
func (OutsideRetention) isLookupResult() {}
func (NotRestorable) isLookupResult()    {}
func (NoRestorable) isLookupResult()     {}

type segment struct {
	history     backupfmt.HistoryRef
	parentCut   opt.Val[backupfmt.Cut]
	childCut    opt.Val[backupfmt.Cut]
	commits     []commitRecord
	frameLookup map[ids.ShardID]map[logentry.LSN]indexedFrame
}

type indexedFrame struct {
	place backupfmt.Place
	frame WALFrame
}

type commitRecord struct {
	info  CommitInfo
	bases opt.Val[backupfmt.BaseState]
}

type cachedManifest struct {
	manifest backupfmt.BaseManifest
	history  backupfmt.HistoryRef
}

type cachedFile struct {
	data   []byte
	sha256 [32]byte
	crc32c uint32
	size   uint64
}

// Destination holds the parsed, validated view of one backup destination
// snapshot. All accessors return copies or immutable values.
type Destination struct {
	destID             backupfmt.DestinationID
	identity           ids.DatabaseHistory
	current            backupfmt.HistoryRef
	logLen             backupfmt.LogIndex
	floor              opt.Val[backupfmt.Floor]
	lastCloseWrittenAt opt.Val[backupfmt.UnixNanos]
	oldestTime         opt.Val[backupfmt.UnixNanos]
	histories          []HistoryInfo
	segments           []segment
	commits            []CommitInfo
	unused             []string
	restorable         opt.Val[RestorableRange]
	manifests          map[string]cachedManifest
	files              map[string]cachedFile
}

// DestinationID returns the destination log ID derived from log item 1.
func (d Destination) DestinationID() backupfmt.DestinationID { return d.destID }

// Identity returns the database ID, history number, and history ID of the
// current history named by the log.
func (d Destination) Identity() ids.DatabaseHistory { return d.identity }

// CurrentHistory returns the HistoryRef of the latest StartItem in the log.
func (d Destination) CurrentHistory() backupfmt.HistoryRef { return d.current }

// LogLen returns the index of the last contiguous log item.
func (d Destination) LogLen() backupfmt.LogIndex { return d.logLen }

// Floor returns the effective Floor from the log, if any item carried one.
func (d Destination) Floor() opt.Val[backupfmt.Floor] { return d.floor }

// LastCloseWrittenAt returns the WrittenAt timestamp of the latest CloseItem in
// the log, if any CloseItem exists.
func (d Destination) LastCloseWrittenAt() opt.Val[backupfmt.UnixNanos] { return d.lastCloseWrittenAt }

// Histories returns all histories started in the log, oldest first.
func (d Destination) Histories() []HistoryInfo { return slices.Clone(d.histories) }

// OpenCommits returns all open commits on the active lineage, oldest first.
func (d Destination) OpenCommits() []CommitInfo {
	if d.commits == nil {
		return nil
	}
	out := make([]CommitInfo, len(d.commits))
	for i, ci := range d.commits {
		out[i] = cloneCommitInfo(ci)
	}
	return out
}

func cloneCommitInfo(ci CommitInfo) CommitInfo {
	ci.Commit.Ends = slices.Clone(ci.Commit.Ends)
	if ci.Commit.WAL != nil {
		wal := slices.Clone(ci.Commit.WAL)
		for i := range wal {
			if in, ok := wal[i].Payload.(backupfmt.InlineWAL); ok {
				in.Frames = bytes.Clone(in.Frames)
				wal[i].Payload = in
			}
		}
		ci.Commit.WAL = wal
	}
	if nb, ok := ci.Commit.Bases.(backupfmt.NewBases); ok {
		nb.State = cloneBaseState(nb.State)
		ci.Commit.Bases = nb
	}
	if ci.Frames != nil {
		frames := slices.Clone(ci.Frames)
		for i := range frames {
			frames[i].Frame.Entry = bytes.Clone(frames[i].Frame.Entry)
		}
		ci.Frames = frames
	}
	return ci
}

// Unused returns the sorted object keys not used by the log or any open
// commit on the active lineage.
func (d Destination) Unused() []string { return slices.Clone(d.unused) }

// Restorable returns the first and last restorable times and any
// non-restorable gaps between them, or opt.None if no commit is restorable.
func (d Destination) Restorable() opt.Val[RestorableRange] {
	r, ok := d.restorable.Get()
	if !ok {
		return opt.None[RestorableRange]()
	}
	r.Gaps = slices.Clone(r.Gaps)
	return opt.Some(r)
}
