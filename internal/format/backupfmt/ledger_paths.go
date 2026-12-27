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

func (h HistoryRef) prefix() string {
	return HistoryIndexPrefix(h.Index) + h.ID.String()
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

// HistoryIndexPrefix returns the prefix of every history column carrying the
// log index, including any losing draft with the same index.
func HistoryIndexPrefix(index LogIndex) string {
	return fmt.Sprintf(historiesDir+"%020d-", index)
}

// AfterHistory returns a name strictly after every object of h and strictly
// before every object of any later history.
func AfterHistory(h HistoryRef) string { return h.prefix() + "0" }

// CommitPrefix returns the prefix of commit objects in h.
func CommitPrefix(h HistoryRef) string { return h.prefix() + commitsDir }

// WALPrefix returns the prefix of WAL objects in h.
func WALPrefix(h HistoryRef) string { return h.prefix() + walsDir }

// FilePrefix returns the prefix of base files and manifests in h.
func FilePrefix(h HistoryRef) string { return h.prefix() + filesDir }

// CommitKey returns the object key of commit seq in h.
func CommitKey(h HistoryRef, seq CommitSeq) (ObjectKey, error) {
	if err := h.Validate(); err != nil {
		return ObjectKey{}, fmt.Errorf("backup commit key: %w", err)
	}
	if seq == 0 {
		return ObjectKey{}, errors.New("backup commit key: seq is 0")
	}
	return ObjectKey{s: CommitPrefix(h) + fmt.Sprintf("%020d", seq)}, nil
}

// WALKey returns the object key for an external WAL object belonging to commit
// seq, uploaded as object n by the process whose first commit is boot, carrying
// the first 16 bytes of the SHA-256 sum.
func WALKey(h HistoryRef, seq, boot CommitSeq, n ObjectSeq, sum [32]byte) (ObjectKey, error) {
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
	return ObjectKey{s: WALPrefix(h) + fmt.Sprintf("%020d-%020d-%020d-%x", seq, boot, n, sum[:16])}, nil
}

// FileKey returns the object key for a base file or manifest of shard,
// uploaded as object n by the process whose first commit is boot, carrying the
// first 16 bytes of the SHA-256 sum.
func FileKey(h HistoryRef, boot CommitSeq, shard ids.ShardID, n ObjectSeq, sum [32]byte) (ObjectKey, error) {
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
	return ObjectKey{s: FilePrefix(h) + fmt.Sprintf("%020d/%s/%020d-%x", boot, shard, n, sum[:16])}, nil
}

// HistoryObject is the parsed form of a history object key: CommitObject,
// WALObject, or FileObject.
type HistoryObject interface {
	isHistoryObject()
}

// CommitObject is a parsed commit key under h/<i>-<id>/main/c/<seq>.
type CommitObject struct {
	History HistoryRef
	Seq     CommitSeq
}

// WALObject is a parsed WAL key under h/<i>-<id>/main/w/<seq>-<boot>-<n>-<hash>.
type WALObject struct {
	History HistoryRef
	Seq     CommitSeq
	Boot    CommitSeq
	N       ObjectSeq
	Hash    [16]byte
}

// FileObject is a parsed base file or manifest key under
// h/<i>-<id>/f/<boot>/<shard>/<n>-<hash>.
type FileObject struct {
	History HistoryRef
	Boot    CommitSeq
	Shard   ids.ShardID
	N       ObjectSeq
	Hash    [16]byte
}

func (CommitObject) isHistoryObject() {}
func (WALObject) isHistoryObject()    {}
func (FileObject) isHistoryObject()   {}

// ParseHistoryObject parses key as a commit, WAL, or base file object key.
func ParseHistoryObject(key ObjectKey) (HistoryObject, bool) {
	rest, ok := strings.CutPrefix(key.s, historiesDir)
	if !ok {
		return nil, false
	}
	name, _, ok := strings.Cut(rest, "/")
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
	tail := rest[len(name):]
	if s, ok := strings.CutPrefix(tail, commitsDir); ok {
		seq, ok := fixed20(s)
		if !ok || seq == 0 {
			return nil, false
		}
		return CommitObject{History: hist, Seq: CommitSeq(seq)}, true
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
		return WALObject{History: hist, Seq: CommitSeq(seq), Boot: CommitSeq(boot), N: ObjectSeq(n), Hash: hash}, true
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
		return FileObject{History: hist, Boot: CommitSeq(boot), Shard: shard, N: ObjectSeq(n), Hash: hash}, true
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
