package backupfmt

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// LogItemVersion is the current format version of a log item.
const LogItemVersion uint32 = 1

// CommitVersion is the current format version of a ledger commit.
const CommitVersion uint32 = 1

// BackupRecordVersion is the current format version of a backup record.
const BackupRecordVersion uint32 = 1

// LogIndex is the 1-based position of an item in a destination log.
type LogIndex uint64

// CommitSeq is the 1-based position of a commit within a history column.
type CommitSeq uint64

// ObjectSeq is the 1-based counter of objects created by one process.
type ObjectSeq uint64

// DurationNanos is a duration in nanoseconds.
type DurationNanos int64

// ItemIDSize is the encoded length of an ItemID in bytes.
const ItemIDSize = 16

// ItemID uniquely identifies one item in a destination log.
type ItemID struct{ b [ItemIDSize]byte }

// NewItemID reads 16 non-zero random bytes from r.
func NewItemID(r io.Reader) (ItemID, error) {
	b, err := readNonZero16("item ID", r)
	return ItemID{b: b}, err
}

// ItemIDFromBytes decodes a 16-byte non-zero ItemID.
func ItemIDFromBytes(b []byte) (ItemID, error) {
	v, err := fromNonZero16("item ID", b)
	return ItemID{b: v}, err
}

// Bytes returns a copy of id's bytes.
func (id ItemID) Bytes() [ItemIDSize]byte { return id.b }

// String returns id as lowercase hexadecimal.
func (id ItemID) String() string { return hex.EncodeToString(id.b[:]) }

// DestinationIDSize is the encoded length of a DestinationID in bytes.
const DestinationIDSize = ItemIDSize

// DestinationID identifies one destination log. It equals the ItemID of log
// item 1.
type DestinationID struct{ b [DestinationIDSize]byte }

// DestinationIDOf returns the DestinationID for log item 1's ItemID.
func DestinationIDOf(firstItemID ItemID) DestinationID {
	return DestinationID(firstItemID)
}

// DestinationIDFromBytes decodes a 16-byte non-zero DestinationID.
func DestinationIDFromBytes(b []byte) (DestinationID, error) {
	v, err := fromNonZero16("destination ID", b)
	return DestinationID{b: v}, err
}

// ParseDestinationID decodes a 32-character lowercase hexadecimal non-zero
// DestinationID.
func ParseDestinationID(s string) (DestinationID, error) {
	b, ok := decodeLowerHex16(s)
	if !ok {
		return DestinationID{}, errors.New("parse destination ID: want 32 lowercase hexadecimal digits")
	}
	if b == ([DestinationIDSize]byte{}) {
		return DestinationID{}, errors.New("parse destination ID: value is all zeros")
	}
	return DestinationID{b: b}, nil
}

// Bytes returns a copy of id's bytes.
func (id DestinationID) Bytes() [DestinationIDSize]byte { return id.b }

// String returns id as 32 lowercase hexadecimal digits.
func (id DestinationID) String() string { return hex.EncodeToString(id.b[:]) }

// ProcessIDSize is the encoded length of a ProcessID in bytes.
const ProcessIDSize = 16

// ProcessID identifies one running backup writer process.
type ProcessID struct{ b [ProcessIDSize]byte }

// NewProcessID reads 16 non-zero random bytes from r.
func NewProcessID(r io.Reader) (ProcessID, error) {
	b, err := readNonZero16("process ID", r)
	return ProcessID{b: b}, err
}

// ProcessIDFromBytes decodes a 16-byte non-zero ProcessID.
func ProcessIDFromBytes(b []byte) (ProcessID, error) {
	v, err := fromNonZero16("process ID", b)
	return ProcessID{b: v}, err
}

// Bytes returns a copy of id's bytes.
func (id ProcessID) Bytes() [ProcessIDSize]byte { return id.b }

// String returns id as lowercase hexadecimal.
func (id ProcessID) String() string { return hex.EncodeToString(id.b[:]) }

// CommitNonceSize is the encoded length of a CommitNonce in bytes.
const CommitNonceSize = 16

// CommitNonce holds 16 random bytes generated for each commit so two copies of
// a running process produce different commit IDs.
type CommitNonce struct{ b [CommitNonceSize]byte }

// NewCommitNonce reads 16 non-zero random bytes from r.
func NewCommitNonce(r io.Reader) (CommitNonce, error) {
	b, err := readNonZero16("commit nonce", r)
	return CommitNonce{b: b}, err
}

// CommitNonceFromBytes decodes a 16-byte non-zero CommitNonce.
func CommitNonceFromBytes(b []byte) (CommitNonce, error) {
	v, err := fromNonZero16("commit nonce", b)
	return CommitNonce{b: v}, err
}

// Bytes returns a copy of n's bytes.
func (n CommitNonce) Bytes() [CommitNonceSize]byte { return n.b }

// String returns n as lowercase hexadecimal.
func (n CommitNonce) String() string { return hex.EncodeToString(n.b[:]) }

// CommitIDSize is the encoded length of a CommitID (SHA-256) in bytes.
const CommitIDSize = sha256.Size

// CommitID is the SHA-256 digest of a deterministically encoded Commit payload.
type CommitID struct{ b [CommitIDSize]byte }

// CommitIDOf returns the CommitID for the encoded commit payload.
func CommitIDOf(payload []byte) CommitID { return CommitID{b: sha256.Sum256(payload)} }

// CommitIDFromBytes decodes a 32-byte non-zero CommitID.
func CommitIDFromBytes(b []byte) (CommitID, error) {
	if len(b) != CommitIDSize {
		return CommitID{}, fmt.Errorf("decode commit ID: got %d bytes, want %d", len(b), CommitIDSize)
	}
	var out [CommitIDSize]byte
	copy(out[:], b)
	if out == ([CommitIDSize]byte{}) {
		return CommitID{}, errors.New("decode commit ID: value is all zeros")
	}
	return CommitID{b: out}, nil
}

// Bytes returns a copy of id's bytes.
func (id CommitID) Bytes() [CommitIDSize]byte { return id.b }

// String returns id as lowercase hexadecimal.
func (id CommitID) String() string { return hex.EncodeToString(id.b[:]) }

func readNonZero16(what string, r io.Reader) ([16]byte, error) {
	if r == nil {
		return [16]byte{}, fmt.Errorf("generate %s: reader is nil", what)
	}
	var b [16]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return [16]byte{}, fmt.Errorf("generate %s: %w", what, err)
	}
	return fromNonZero16(what, b[:])
}

func fromNonZero16(what string, b []byte) ([16]byte, error) {
	if len(b) != 16 {
		return [16]byte{}, fmt.Errorf("decode %s: got %d bytes, want 16", what, len(b))
	}
	var out [16]byte
	copy(out[:], b)
	if out == ([16]byte{}) {
		return [16]byte{}, fmt.Errorf("decode %s: value is all zeros", what)
	}
	return out, nil
}

// HistoryRef names the commit column of one history. Index is the log index of
// the start item that began the history.
type HistoryRef struct {
	Index LogIndex
	ID    ids.HistoryID
}

// Validate reports whether h holds a non-zero log index and history ID.
func (h HistoryRef) Validate() error {
	if h.Index == 0 {
		return errors.New("history ref: index is 0")
	}
	if h.ID == (ids.HistoryID{}) {
		return errors.New("history ref: history ID is zero")
	}
	return nil
}

// Place identifies a commit by its history column log index and commit number.
// Places have one total order: by History, then by Seq.
type Place struct {
	History LogIndex
	Seq     CommitSeq
}

// Validate reports whether both History and Seq are at least 1.
func (p Place) Validate() error {
	if p.History == 0 {
		return errors.New("place: history index is 0")
	}
	if p.Seq == 0 {
		return errors.New("place: commit seq is 0")
	}
	return nil
}

// Compare orders p against other by History, then by Seq.
func (p Place) Compare(other Place) int {
	if c := cmp.Compare(p.History, other.History); c != 0 {
		return c
	}
	return cmp.Compare(p.Seq, other.Seq)
}

// Before reports whether p precedes other.
func (p Place) Before(other Place) bool { return p.Compare(other) < 0 }

// Floor records the closed prefix and oldest restorable point of a log.
type Floor struct {
	// Closed is the first place still retained for WAL and commits; places
	// before it are closed.
	Closed Place
	// Oldest is the first commit that a restore can choose.
	Oldest Place
	// OldestTime is the first time that the search maps to Oldest: one
	// nanosecond after the cut of the commit before it. When Oldest is the
	// first commit of a history with an open parent, it is the cut time of
	// Oldest. When Oldest is the first commit of a history and no parent
	// history is open, it is the latest cut time of its bases.
	OldestTime UnixNanos
}

// Validate reports whether both places are valid and Oldest is not before
// Closed.
func (f Floor) Validate() error {
	if err := f.Closed.Validate(); err != nil {
		return fmt.Errorf("floor closed: %w", err)
	}
	if err := f.Oldest.Validate(); err != nil {
		return fmt.Errorf("floor oldest: %w", err)
	}
	if f.Oldest.Before(f.Closed) {
		return fmt.Errorf("floor oldest %v is before closed %v", f.Oldest, f.Closed)
	}
	return nil
}

// Cut records the point up to which a parent history belongs to a successor
// history created by a takeover.
type Cut struct {
	History  HistoryRef
	Seq      CommitSeq
	CommitID CommitID
	ToTime   UnixNanos
}

// Validate reports whether c holds a valid history ref, non-zero commit seq,
// and non-zero commit ID.
func (c Cut) Validate() error {
	if err := c.History.Validate(); err != nil {
		return fmt.Errorf("cut: %w", err)
	}
	if c.Seq == 0 {
		return errors.New("cut: commit seq is 0")
	}
	if c.CommitID == (CommitID{}) {
		return errors.New("cut: commit ID is zero")
	}
	return nil
}

// Item is a sealed decision stored in a destination log: StartItem or
// CloseItem.
//
//sumtype:decl
type Item interface {
	isItem()
	ItemVersion() uint32
	ItemID() ItemID
	ItemWrittenAt() UnixNanos
	ItemIdentity() ids.DatabaseHistory
	ItemCurrent() HistoryRef
	ItemFloor() opt.Val[Floor]
}

// StartItem starts a history: of a new database, at a new destination, or by a
// takeover when Cut is present.
type StartItem struct {
	Version   uint32
	ID        ItemID
	WrittenAt UnixNanos
	Identity  ids.DatabaseHistory
	Current   HistoryRef
	Cut       opt.Val[Cut]
	Floor     opt.Val[Floor]
}

func (StartItem) isItem() {}

// ItemVersion returns s.Version.
func (s StartItem) ItemVersion() uint32 { return s.Version }

// ItemID returns s.ID.
func (s StartItem) ItemID() ItemID { return s.ID }

// ItemWrittenAt returns s.WrittenAt.
func (s StartItem) ItemWrittenAt() UnixNanos { return s.WrittenAt }

// ItemIdentity returns s.Identity.
func (s StartItem) ItemIdentity() ids.DatabaseHistory { return s.Identity }

// ItemCurrent returns s.Current.
func (s StartItem) ItemCurrent() HistoryRef { return s.Current }

// ItemFloor returns s.Floor.
func (s StartItem) ItemFloor() opt.Val[Floor] { return s.Floor }

// CloseItem records that places before Floor.Closed are no longer used and
// carries the writer's retention setting.
type CloseItem struct {
	Version   uint32
	ID        ItemID
	WrittenAt UnixNanos
	Identity  ids.DatabaseHistory
	Current   HistoryRef
	Floor     Floor
	Retention DurationNanos
}

func (CloseItem) isItem() {}

// ItemVersion returns c.Version.
func (c CloseItem) ItemVersion() uint32 { return c.Version }

// ItemID returns c.ID.
func (c CloseItem) ItemID() ItemID { return c.ID }

// ItemWrittenAt returns c.WrittenAt.
func (c CloseItem) ItemWrittenAt() UnixNanos { return c.WrittenAt }

// ItemIdentity returns c.Identity.
func (c CloseItem) ItemIdentity() ids.DatabaseHistory { return c.Identity }

// ItemCurrent returns c.Current.
func (c CloseItem) ItemCurrent() HistoryRef { return c.Current }

// ItemFloor returns c.Floor wrapped in opt.Some.
func (c CloseItem) ItemFloor() opt.Val[Floor] { return opt.Some(c.Floor) }

// ShardEnd records the shipped tail of one shard at a commit.
type ShardEnd struct {
	ShardID           ids.ShardID
	LSN               logentry.LSN
	WalBytesSinceBase uint64
	HoleLSN           opt.Val[logentry.LSN]
}

// WalPayload is a sealed WAL payload: InlineWAL or ObjectWAL.
//
//sumtype:decl
type WalPayload interface {
	isWalPayload()
}

// InlineWAL stores WAL frame bytes directly in the commit object.
type InlineWAL struct {
	Frames []byte
}

// ObjectWAL references a WAL object stored outside the commit object.
type ObjectWAL struct {
	Key ObjectKey
}

func (InlineWAL) isWalPayload() {}
func (ObjectWAL) isWalPayload() {}

// CommitWAL carries archived WAL frames for one shard in a commit.
type CommitWAL struct {
	ShardID  ids.ShardID
	FirstLSN logentry.LSN
	LastLSN  logentry.LSN
	Payload  WalPayload
}

// ShardBase describes the newest base checkpoint of one shard.
type ShardBase struct {
	ShardID       ids.ShardID
	CheckpointLSN logentry.LSN
	CutTime       UnixNanos
	Manifest      ObjectKey
	LiveBytes     uint64
	WalFrom       Place
	TakenAt       UnixNanos
}

// BaseState holds the newest base checkpoint of each shard.
type BaseState struct {
	Bases []ShardBase
}

// CommitBases is a sealed description of the base state at a commit:
// NoBases, NewBases, or BasesAt.
//
//sumtype:decl
type CommitBases interface {
	isCommitBases()
}

// NoBases indicates that no commit up to this one has published base state.
type NoBases struct{}

// NewBases carries the updated BaseState directly in the commit. It has at
// least one base; NoBases is the only form for none.
type NewBases struct {
	State BaseState
}

// BasesAt references an earlier commit in the same history that holds the
// current BaseState.
type BasesAt struct {
	Seq CommitSeq
}

func (NoBases) isCommitBases()  {}
func (NewBases) isCommitBases() {}
func (BasesAt) isCommitBases()  {}

// Commit holds the decoded payload of one commit object in a history column.
type Commit struct {
	Version          uint32
	Place            Place
	PreviousCommitID opt.Val[CommitID]
	BootSeq          CommitSeq
	BootID           ProcessID
	CutTime          UnixNanos
	// CutDate is the wall-clock date of CutTime when it differs from CutTime.
	// When None, the date is CutTime.
	CutDate opt.Val[UnixNanos]
	// LastDated is the last commit before this one that has CutDate set.
	LastDated      opt.Val[Place]
	Restorable     bool
	LastRestorable opt.Val[Place]
	Ends           []ShardEnd
	WAL            []CommitWAL
	Bases          CommitBases
	Nonce          CommitNonce
}

// Date returns the wall-clock date of c's cut: CutDate when set, and
// otherwise CutTime.
func (c Commit) Date() UnixNanos {
	if d, ok := c.CutDate.Get(); ok {
		return d
	}
	return c.CutTime
}

// KnownItem pairs a log item with its 1-based log index.
type KnownItem struct {
	Index LogIndex
	Item  Item
}

// CommitRef pairs a commit sequence number with its CommitID.
type CommitRef struct {
	Seq CommitSeq
	ID  CommitID
}

// BackupSource names the destination, history, and cut from which a restored
// data directory originated. FirstLocalChange records the time of the first
// client-initiated change after the restore.
type BackupSource struct {
	DestinationID    DestinationID
	DatabaseID       ids.DatabaseID
	Current          HistoryRef
	Cut              Cut
	FirstLocalChange opt.Val[UnixNanos]
}

// LocalHistoryState is a sealed description of what a data directory knows
// about one destination: KnownLog or OpenStart.
//
//sumtype:decl
type LocalHistoryState interface {
	isLocalHistoryState()
}

// KnownLog describes a destination whose log item 1 is known to this data
// directory.
type KnownLog struct {
	DestinationID DestinationID
	LastItem      KnownItem
	LastCommit    opt.Val[CommitRef]
	SentCommitIDs []CommitID
}

// MaxSentItemIDs bounds OpenStart.SentItemIDs.
const MaxSentItemIDs = 64

// OpenStart is log item 1 that a data directory wants to make at a destination,
// as long as it does not know the result of its creates. Identity names the
// history with which the log begins.
type OpenStart struct {
	Identity ids.DatabaseHistory
	// SentItemIDs holds the ID of each create of log item 1 that was sent, the
	// last one at the end. Each ID is durable before its create is sent, and is
	// sent only once. A record has an OpenStart only with at least one ID.
	SentItemIDs []ItemID
}

func (KnownLog) isLocalHistoryState()  {}
func (OpenStart) isLocalHistoryState() {}

// LocalHistory holds what a data directory knows about its history at one
// destination.
type LocalHistory struct {
	URL   string
	State LocalHistoryState
}

// SupersededMark records that this data directory saw a newer history for
// Identity at some destination.
type SupersededMark struct {
	Identity  ids.DatabaseHistory
	ByHistory ids.HistoryNumber
}

// Validate reports whether m holds a valid identity and a non-zero superseding
// history number.
func (m SupersededMark) Validate() error {
	if err := m.Identity.Validate(); err != nil {
		return err
	}
	if m.ByHistory == 0 {
		return errors.New("superseding history number is 0")
	}
	return nil
}

// TakeoverSourceKind classifies the data directory running a takeover.
type TakeoverSourceKind uint8

const (
	// TakeoverSourceRestored marks a directory produced by osmia restore.
	TakeoverSourceRestored TakeoverSourceKind = iota + 1
	// TakeoverSourceExisting marks a directory that belonged to an existing database.
	TakeoverSourceExisting
)

// String returns the external string representation of k.
func (k TakeoverSourceKind) String() string {
	switch k {
	case TakeoverSourceRestored:
		return "restored"
	case TakeoverSourceExisting:
		return "existing"
	}
	return ""
}

// Validate reports whether k is a known source kind.
func (k TakeoverSourceKind) Validate() error {
	switch k {
	case TakeoverSourceRestored, TakeoverSourceExisting:
		return nil
	default:
		return fmt.Errorf("takeover source kind %d is invalid", k)
	}
}

// TakeoverNoCutReason explains why a takeover has no parent cut.
type TakeoverNoCutReason uint8

const (
	// TakeoverNoCutClosed means the cut commit lies before the destination
	// log's oldest restorable place.
	TakeoverNoCutClosed TakeoverNoCutReason = iota + 1
	// TakeoverNoCutNoCommit means no commit of the data directory ever arrived
	// at the destination.
	TakeoverNoCutNoCommit
)

// Validate reports whether r is a known reason.
func (r TakeoverNoCutReason) Validate() error {
	switch r {
	case TakeoverNoCutClosed, TakeoverNoCutNoCommit:
		return nil
	default:
		return fmt.Errorf("takeover no-cut reason %d is invalid", r)
	}
}

// TakeoverParent is the sealed parent of a takeover's new history:
// TakeoverParentCut or TakeoverNoParent.
//
//sumtype:decl
type TakeoverParent interface {
	isTakeoverParent()
}

// TakeoverParentCut is the history and time that the new history continues
// from.
type TakeoverParentCut struct {
	HistoryNumber ids.HistoryNumber
	CutTime       UnixNanos
	// Restorable is false when the cut commit lies inside an unrestorable
	// range.
	Restorable bool
}

// TakeoverNoParent reports that the new history has no parent, and why.
type TakeoverNoParent struct {
	Reason TakeoverNoCutReason
}

func (TakeoverParentCut) isTakeoverParent() {}
func (TakeoverNoParent) isTakeoverParent()  {}

// TakeoverSummary holds the fields displayed for a takeover plan or state.
type TakeoverSummary struct {
	DatabaseID            ids.DatabaseID
	PreviousHistoryNumber ids.HistoryNumber
	HistoryNumber         ids.HistoryNumber
	HistoryID             ids.HistoryID
	Parent                TakeoverParent
	SourceKind            TakeoverSourceKind
	ShardCount            uint64
	DiscardedFrom         opt.Val[UnixNanos]
	DiscardedTo           opt.Val[UnixNanos]
	UploadedBytes         uint64
	ReusedBytes           uint64
}

// Validate checks internal consistency of s.
func (s TakeoverSummary) Validate() error {
	if s.DatabaseID == (ids.DatabaseID{}) {
		return errors.New("takeover summary: database ID is zero")
	}
	if s.PreviousHistoryNumber == 0 {
		return errors.New("takeover summary: previous history number is 0")
	}
	if s.HistoryNumber != s.PreviousHistoryNumber+1 {
		return fmt.Errorf("takeover summary: history number %d is not previous history %d + 1", s.HistoryNumber, s.PreviousHistoryNumber)
	}
	if s.HistoryID == (ids.HistoryID{}) {
		return errors.New("takeover summary: history ID is zero")
	}
	if err := s.SourceKind.Validate(); err != nil {
		return fmt.Errorf("takeover summary: %w", err)
	}
	switch p := s.Parent.(type) {
	case TakeoverParentCut:
		if p.HistoryNumber == 0 || p.HistoryNumber > s.PreviousHistoryNumber {
			return fmt.Errorf("takeover summary: parent history number %d is outside 1..%d", p.HistoryNumber, s.PreviousHistoryNumber)
		}
	case TakeoverNoParent:
		if err := p.Reason.Validate(); err != nil {
			return fmt.Errorf("takeover summary: %w", err)
		}
	default:
		return fmt.Errorf("takeover summary: parent %T is invalid", s.Parent)
	}
	if s.DiscardedFrom.IsSome() != s.DiscardedTo.IsSome() {
		return errors.New("takeover summary: discarded_from and discarded_to must be set together")
	}
	return nil
}

// TakeoverDraft holds the destination and history metadata shared across all
// non-none takeover states. It is stored outside BackupRecord.Histories until
// the first start after a won takeover.
type TakeoverDraft struct {
	// URL holds the canonical objstore.Name of the destination.
	URL           string
	DestinationID DestinationID
	LastItemIndex LogIndex
	LastItemID    ItemID
	HistoryID     ids.HistoryID
	Summary       TakeoverSummary
}

// Validate checks internal consistency of d.
func (d TakeoverDraft) Validate() error {
	if d.URL == "" {
		return errors.New("takeover draft: url is empty")
	}
	if d.DestinationID == (DestinationID{}) {
		return errors.New("takeover draft: destination ID is zero")
	}
	if d.LastItemIndex == 0 {
		return errors.New("takeover draft: last item index is 0")
	}
	if d.LastItemID == (ItemID{}) {
		return errors.New("takeover draft: last item ID is zero")
	}
	if d.HistoryID == (ids.HistoryID{}) {
		return errors.New("takeover draft: history ID is zero")
	}
	if err := d.Summary.Validate(); err != nil {
		return err
	}
	if d.Summary.HistoryID != d.HistoryID {
		return errors.New("takeover draft: summary history ID does not match draft history ID")
	}
	return nil
}

// TakeoverState is the sealed state of a takeover in BackupRecord:
// TakeoverNone, TakeoverSending, TakeoverAsked, or TakeoverWon.
type TakeoverState interface {
	isTakeoverState()
}

// TakeoverNone means no takeover is in progress or awaiting its first start.
type TakeoverNone struct{}

// TakeoverSending records that base uploads started before saving any switch
// item to send.
type TakeoverSending struct {
	Draft TakeoverDraft
}

// TakeoverAsked records that the takeover is committed to sending StartBytes
// for the switch item and cannot be undone.
type TakeoverAsked struct {
	Draft      TakeoverDraft
	Commit1ID  CommitID
	StartBytes []byte
}

// TakeoverWon records that the takeover's switch item won and awaits the first
// server start to apply Identity (and pause unfinished jobs when Restored).
type TakeoverWon struct {
	Draft      TakeoverDraft
	Commit1ID  CommitID
	StartBytes []byte
	Identity   ids.DatabaseHistory
	Restored   bool
}

func (TakeoverNone) isTakeoverState()    {}
func (TakeoverSending) isTakeoverState() {}
func (TakeoverAsked) isTakeoverState()   {}
func (TakeoverWon) isTakeoverState()     {}

// BackupRecord holds what a data directory knows about the destinations it
// wrote to, most recent first.
type BackupRecord struct {
	Version    uint32
	Histories  []LocalHistory
	Source     opt.Val[BackupSource]
	Superseded opt.Val[SupersededMark]
	Takeover   TakeoverState
}
