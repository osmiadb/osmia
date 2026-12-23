package backupfmt

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
)

// MaxBaseGen is the largest generation number formatted in a fixed 10-digit
// base directory name.
const MaxBaseGen BaseGen = 9_999_999_999

// BaseGen is the monotonically increasing generation number of a base
// checkpoint at one checkpoint LSN.
type BaseGen uint64

// ObjectKey is a validated logical key inside a backup destination.
type ObjectKey struct {
	s string
}

// String returns the canonical slash-separated key string.
func (k ObjectKey) String() string { return k.s }

// IdentName implements dberr.Named.
func (k ObjectKey) IdentName() string { return k.s }

// WriterID is a validated backup writer identifier.
// The zero value is empty and rejected by WatermarksKey and EncodeNodeWatermarks.
type WriterID struct {
	s string
}

// ParseWriterID validates s as a backup writer identifier: 1..128 ASCII bytes
// of [a-zA-Z0-9_.-], rejecting ".", "..", and any ".." substring.
func ParseWriterID(s string) (WriterID, error) {
	if len(s) == 0 || len(s) > 128 {
		return WriterID{}, fmt.Errorf("backup writer ID: length %d outside 1..128", len(s))
	}
	if s == "." || s == ".." || strings.Contains(s, "..") {
		return WriterID{}, fmt.Errorf("backup writer ID %q: invalid path component", s)
	}
	for i := range len(s) {
		c := s[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if !isAlpha && !isDigit && c != '_' && c != '-' && c != '.' {
			return WriterID{}, fmt.Errorf("backup writer ID %q: invalid character at byte %d", s, i)
		}
	}
	return WriterID{s: s}, nil
}

// String returns the validated writer identifier string.
func (id WriterID) String() string { return id.s }

// IdentName implements dberr.Named.
func (id WriterID) IdentName() string { return id.s }

// MarkerKey returns the key of the destination ownership marker object.
func MarkerKey() ObjectKey { return ObjectKey{s: "marker"} }

// WatermarksKey returns the key "watermarks/<writer>.pb" for writer.
func WatermarksKey(writer WriterID) (ObjectKey, error) {
	if writer == (WriterID{}) {
		return ObjectKey{}, errors.New("backup watermarks key: writer ID is zero")
	}
	return ObjectKey{s: "watermarks/" + writer.s + ".pb"}, nil
}

// ObjectBlobKey returns the key "shards/<id>/objects/<sha256>" for shard and
// the SHA-256 digest of the payload bytes without the 32-byte envelope.
func ObjectBlobKey(shard ids.ShardID, sha256Digest [32]byte) (ObjectKey, error) {
	if !shardmap.IsValidShardID(shard) {
		return ObjectKey{}, fmt.Errorf("backup shard ID %q is not a canonical shard ID", shard)
	}
	return ObjectKey{s: "shards/" + string(shard) + "/objects/" + hex.EncodeToString(sha256Digest[:])}, nil
}

// BaseManifestKey returns the key
// "shards/<id>/bases/<lsn_20d>-<gen_10d>/manifest.pb".
func BaseManifestKey(shard ids.ShardID, checkpointLSN logentry.LSN, gen BaseGen) (ObjectKey, error) {
	if !shardmap.IsValidShardID(shard) {
		return ObjectKey{}, fmt.Errorf("backup shard ID %q is not a canonical shard ID", shard)
	}
	if gen > MaxBaseGen {
		return ObjectKey{}, fmt.Errorf("backup base manifest key: generation %d exceeds max %d", gen, MaxBaseGen)
	}
	return ObjectKey{s: fmt.Sprintf("shards/%s/bases/%020d-%010d/manifest.pb", shard, checkpointLSN, gen)}, nil
}

// WalSegmentKey returns the key
// "shards/<id>/wal/<first_20d>-<last_20d>.wal".
func WalSegmentKey(shard ids.ShardID, firstLSN, lastLSN logentry.LSN) (ObjectKey, error) {
	if !shardmap.IsValidShardID(shard) {
		return ObjectKey{}, fmt.Errorf("backup shard ID %q is not a canonical shard ID", shard)
	}
	if firstLSN == 0 {
		return ObjectKey{}, errors.New("backup WAL segment key: first LSN is 0")
	}
	if lastLSN < firstLSN {
		return ObjectKey{}, fmt.Errorf("backup WAL segment key: last LSN %d is before first LSN %d", lastLSN, firstLSN)
	}
	return ObjectKey{s: fmt.Sprintf("shards/%s/wal/%020d-%020d.wal", shard, firstLSN, lastLSN)}, nil
}

func validateBaseFilePath(p string) error {
	if len(p) == 0 {
		return errors.New("backup file path is empty")
	}
	if p[0] == '/' || p[len(p)-1] == '/' {
		return fmt.Errorf("backup file path %q must be relative without leading or trailing slash", p)
	}
	for i := range len(p) {
		c := p[i]
		if c == '\\' || c < 0x20 || c == 0x7f {
			return fmt.Errorf("backup file path %q contains forbidden byte at %d", p, i)
		}
	}
	for seg := range strings.SplitSeq(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("backup file path %q contains invalid segment %q", p, seg)
		}
	}
	return nil
}
