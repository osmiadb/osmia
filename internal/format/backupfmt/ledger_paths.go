package backupfmt

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
)

const (
	logDir       = "log/"
	historiesDir = "h/"
	mainStream   = "/main/"
	commitsDir   = mainStream + "c/"
	walsDir      = mainStream + "w/"
	filesDir     = "/f/"
)

// HistoriesPrefix is the prefix of every object belonging to any history.
const HistoriesPrefix = historiesDir

func (h HistoryRef) prefix(dest DestinationID) string {
	return HistoryIndexPrefix(dest, h.Index) + h.ID.String()
}

// FirstItemKey returns the object key of log item 1.
func FirstItemKey() ObjectKey {
	return ObjectKey{s: fmt.Sprintf(logDir+"%020d", 1)}
}

// ItemKey returns the object key of the log item at index in the destination
// log identified by destID. Item 1 uses FirstItemKey; items at index 2 and
// above include destID as 32 lowercase hexadecimal digits.
func ItemKey(index LogIndex, destID DestinationID) (ObjectKey, error) {
	if index == 0 {
		return ObjectKey{}, errors.New("backup log item key: index is 0")
	}
	if destID == (DestinationID{}) {
		return ObjectKey{}, errors.New("backup log item key: destination ID is zero")
	}
	if index == 1 {
		return FirstItemKey(), nil
	}
	return ObjectKey{s: fmt.Sprintf(logDir+"%020d-%s", index, destID.String())}, nil
}

// DestinationPrefix returns the prefix of every history object belonging to
// the destination log identified by dest.
func DestinationPrefix(dest DestinationID) string {
	return historiesDir + dest.String() + "/"
}

// HistoryIndexPrefix returns the prefix of every history column under dest
// carrying the log index, including any losing draft with the same index.
func HistoryIndexPrefix(dest DestinationID, index LogIndex) string {
	return fmt.Sprintf("%s%020d-", DestinationPrefix(dest), index)
}

// HistoryPrefix returns the prefix of every object belonging to h under dest.
func HistoryPrefix(dest DestinationID, h HistoryRef) string { return h.prefix(dest) + "/" }

// AfterHistory returns a name strictly after every object of h under dest and
// strictly before every object of any later history under dest.
func AfterHistory(dest DestinationID, h HistoryRef) string { return h.prefix(dest) + "0" }

// CommitPrefix returns the prefix of commit objects in h under dest.
func CommitPrefix(dest DestinationID, h HistoryRef) string { return h.prefix(dest) + commitsDir }

// WALPrefix returns the prefix of WAL objects in h under dest.
func WALPrefix(dest DestinationID, h HistoryRef) string { return h.prefix(dest) + walsDir }

// FilePrefix returns the prefix of base files and manifests in h under dest.
func FilePrefix(dest DestinationID, h HistoryRef) string { return h.prefix(dest) + filesDir }

// CommitKey returns the object key of commit seq in h under dest.
func CommitKey(dest DestinationID, h HistoryRef, seq CommitSeq) (ObjectKey, error) {
	if dest == (DestinationID{}) {
		return ObjectKey{}, errors.New("backup commit key: destination ID is zero")
	}
	if err := h.Validate(); err != nil {
		return ObjectKey{}, fmt.Errorf("backup commit key: %w", err)
	}
	if seq == 0 {
		return ObjectKey{}, errors.New("backup commit key: seq is 0")
	}
	return ObjectKey{s: CommitPrefix(dest, h) + fmt.Sprintf("%020d", seq)}, nil
}

// WALKey returns the object key for an external WAL object belonging to commit
// seq in h under dest, uploaded as object n by the process whose first commit
// is boot, carrying the first 16 bytes of the SHA-256 sum.
func WALKey(dest DestinationID, h HistoryRef, seq, boot CommitSeq, n ObjectSeq, sum [32]byte) (ObjectKey, error) {
	if dest == (DestinationID{}) {
		return ObjectKey{}, errors.New("backup WAL key: destination ID is zero")
	}
	if err := h.Validate(); err != nil {
		return ObjectKey{}, fmt.Errorf("backup WAL key: %w", err)
	}
	if seq == 0 {
		return ObjectKey{}, errors.New("backup WAL key: seq is 0")
	}
	if boot == 0 {
		return ObjectKey{}, errors.New("backup WAL key: boot seq is 0")
	}
	if n == 0 {
		return ObjectKey{}, errors.New("backup WAL key: object seq is 0")
	}
	return ObjectKey{s: WALPrefix(dest, h) + fmt.Sprintf("%020d-%020d-%020d-%x", seq, boot, n, sum[:16])}, nil
}

// FileKey returns the object key for a base file or manifest of shard in h
// under dest, uploaded as object n by the process whose first commit is boot,
// carrying the first 16 bytes of the SHA-256 sum.
func FileKey(dest DestinationID, h HistoryRef, boot CommitSeq, shard ids.ShardID, n ObjectSeq, sum [32]byte) (ObjectKey, error) {
	if dest == (DestinationID{}) {
		return ObjectKey{}, errors.New("backup file key: destination ID is zero")
	}
	if err := h.Validate(); err != nil {
		return ObjectKey{}, fmt.Errorf("backup file key: %w", err)
	}
	if boot == 0 {
		return ObjectKey{}, errors.New("backup file key: boot seq is 0")
	}
	if !shardmap.IsValidShardID(shard) {
		return ObjectKey{}, fmt.Errorf("backup file key: shard ID %q is not a canonical shard ID", shard)
	}
	if n == 0 {
		return ObjectKey{}, errors.New("backup file key: object seq is 0")
	}
	return ObjectKey{s: FilePrefix(dest, h) + fmt.Sprintf("%020d/%s/%020d-%x", boot, shard, n, sum[:16])}, nil
}

// HistoryObject is the parsed form of a history object key: CommitObject,
// WALObject, or FileObject.
type HistoryObject interface {
	ObjectDestination() DestinationID
	ObjectHistory() HistoryRef
	isHistoryObject()
}

// CommitObject is a parsed commit key under h/<dest>/<i>-<id>/main/c/<seq>.
type CommitObject struct {
	Destination DestinationID
	History     HistoryRef
	Seq         CommitSeq
}

// WALObject is a parsed WAL key under
// h/<dest>/<i>-<id>/main/w/<seq>-<boot>-<n>-<hash>.
type WALObject struct {
	Destination DestinationID
	History     HistoryRef
	Seq         CommitSeq
	Boot        CommitSeq
	N           ObjectSeq
	Hash        [16]byte
}

// FileObject is a parsed base file or manifest key under
// h/<dest>/<i>-<id>/f/<boot>/<shard>/<n>-<hash>.
type FileObject struct {
	Destination DestinationID
	History     HistoryRef
	Boot        CommitSeq
	Shard       ids.ShardID
	N           ObjectSeq
	Hash        [16]byte
}

func (o CommitObject) ObjectDestination() DestinationID { return o.Destination }
func (o WALObject) ObjectDestination() DestinationID    { return o.Destination }
func (o FileObject) ObjectDestination() DestinationID   { return o.Destination }

func (o CommitObject) ObjectHistory() HistoryRef { return o.History }
func (o WALObject) ObjectHistory() HistoryRef    { return o.History }
func (o FileObject) ObjectHistory() HistoryRef   { return o.History }

func (CommitObject) isHistoryObject() {}
func (WALObject) isHistoryObject()    {}
func (FileObject) isHistoryObject()   {}

// ParseHistoryObject parses key as a commit, WAL, or base file object key.
func ParseHistoryObject(key ObjectKey) (HistoryObject, bool) {
	rest, ok := strings.CutPrefix(key.s, historiesDir)
	if !ok {
		return nil, false
	}
	destStr, afterDest, ok := strings.Cut(rest, "/")
	if !ok {
		return nil, false
	}
	destID, err := ParseDestinationID(destStr)
	if err != nil {
		return nil, false
	}
	name, _, ok := strings.Cut(afterDest, "/")
	if !ok {
		return nil, false
	}
	first, idStr, ok := strings.Cut(name, "-")
	if !ok {
		return nil, false
	}
	rawIndex, ok := fixed20(first)
	if !ok || rawIndex == 0 {
		return nil, false
	}
	hid, err := ids.ParseHistoryID(idStr)
	if err != nil {
		return nil, false
	}
	hist := HistoryRef{Index: LogIndex(rawIndex), ID: hid}
	tail := afterDest[len(name):]
	if s, ok := strings.CutPrefix(tail, commitsDir); ok {
		seq, ok := fixed20(s)
		if !ok || seq == 0 {
			return nil, false
		}
		return CommitObject{Destination: destID, History: hist, Seq: CommitSeq(seq)}, true
	}
	if s, ok := strings.CutPrefix(tail, walsDir); ok {
		seqStr, own, ok := strings.Cut(s, "-")
		if !ok {
			return nil, false
		}
		bootStr, object, ok := strings.Cut(own, "-")
		if !ok {
			return nil, false
		}
		seq, ok := fixed20(seqStr)
		boot, ok2 := fixed20(bootStr)
		n, hash, ok3 := parseSent(object)
		if !ok || !ok2 || !ok3 || seq == 0 || boot == 0 || n == 0 {
			return nil, false
		}
		return WALObject{Destination: destID, History: hist, Seq: CommitSeq(seq), Boot: CommitSeq(boot), N: ObjectSeq(n), Hash: hash}, true
	}
	if s, ok := strings.CutPrefix(tail, filesDir); ok {
		bootStr, own, ok := strings.Cut(s, "/")
		if !ok {
			return nil, false
		}
		shardStr, object, ok := strings.Cut(own, "/")
		if !ok {
			return nil, false
		}
		shard := ids.ShardID(shardStr)
		boot, ok := fixed20(bootStr)
		n, hash, ok2 := parseSent(object)
		if !ok || !ok2 || boot == 0 || n == 0 || !shardmap.IsValidShardID(shard) {
			return nil, false
		}
		return FileObject{Destination: destID, History: hist, Boot: CommitSeq(boot), Shard: shard, N: ObjectSeq(n), Hash: hash}, true
	}
	return nil, false
}

func parseSent(s string) (uint64, [16]byte, bool) {
	nStr, sumStr, ok := strings.Cut(s, "-")
	if !ok {
		return 0, [16]byte{}, false
	}
	v, ok := fixed20(nStr)
	if !ok {
		return 0, [16]byte{}, false
	}
	sum, ok := decodeLowerHex16(sumStr)
	return v, sum, ok
}

func decodeLowerHex16(s string) ([16]byte, bool) {
	var out [16]byte
	if len(s) != 32 {
		return out, false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return out, false
		}
	}
	if _, err := hex.Decode(out[:], []byte(s)); err != nil {
		return out, false
	}
	return out, true
}

func fixed20(s string) (uint64, bool) {
	if len(s) != 20 {
		return 0, false
	}
	return parseFixedUint(s)
}

// LogItemKey is a parsed object key under log/. Destination is unset only when
// Index is 1.
type LogItemKey struct {
	Index       LogIndex
	Destination opt.Val[DestinationID]
}

// ParseLogItemKey parses key as a log item key: log/<20d=1> or
// log/<20d>=2-<32 lowercase hex non-zero>.
func ParseLogItemKey(key ObjectKey) (LogItemKey, bool) {
	name, ok := strings.CutPrefix(key.s, logDir)
	if !ok {
		return LogItemKey{}, false
	}
	if idxStr, destStr, hasDash := strings.Cut(name, "-"); hasDash {
		v, ok := fixed20(idxStr)
		if !ok || v < 2 {
			return LogItemKey{}, false
		}
		destID, err := ParseDestinationID(destStr)
		if err != nil {
			return LogItemKey{}, false
		}
		return LogItemKey{Index: LogIndex(v), Destination: opt.Some(destID)}, true
	}
	v, ok := fixed20(name)
	if !ok || v != 1 {
		return LogItemKey{}, false
	}
	return LogItemKey{Index: 1}, true
}

func parseLedgerKey(s string) (ObjectKey, bool) {
	key := ObjectKey{s: s}
	if _, ok := ParseLogItemKey(key); ok {
		return key, true
	}
	_, ok := ParseHistoryObject(key)
	return key, ok
}
