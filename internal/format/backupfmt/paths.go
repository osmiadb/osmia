package backupfmt

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math"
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

// CreateCheckKey returns the key of the object that shows whether the destination
// refuses to create an object that exists. No reader of a backup reads it.
func CreateCheckKey() ObjectKey { return ObjectKey{s: "create-check"} }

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

// ParseObjectKey parses a canonical backup object key: a key of the ledger, or
// a key produced by MarkerKey, CreateCheckKey, WatermarksKey, ObjectBlobKey,
// BaseManifestKey, or WalSegmentKey.
func ParseObjectKey(s string) (ObjectKey, error) {
	switch s {
	case "marker":
		return MarkerKey(), nil
	case "create-check":
		return CreateCheckKey(), nil
	}
	if key, ok := parseLedgerKey(s); ok {
		return key, nil
	}
	if rest, ok := strings.CutPrefix(s, "watermarks/"); ok {
		writerStr, hasSuffix := strings.CutSuffix(rest, ".pb")
		if !hasSuffix {
			return ObjectKey{}, errors.New("backup object key: unrecognized format")
		}
		writer, err := ParseWriterID(writerStr)
		if err != nil {
			return ObjectKey{}, errors.New("backup object key: invalid writer ID")
		}
		return WatermarksKey(writer)
	}
	if rest, ok := strings.CutPrefix(s, "shards/"); ok {
		shardStr, tail, ok := strings.Cut(rest, "/")
		if !ok {
			return ObjectKey{}, errors.New("backup object key: unrecognized format")
		}
		shard := ids.ShardID(shardStr)
		if !shardmap.IsValidShardID(shard) {
			return ObjectKey{}, errors.New("backup object key: invalid shard ID")
		}
		if hexStr, ok := strings.CutPrefix(tail, "objects/"); ok {
			digest, ok := decodeLowerHex32(hexStr)
			if !ok {
				return ObjectKey{}, errors.New("backup object key: invalid object digest")
			}
			return ObjectBlobKey(shard, digest)
		}
		if baseRest, ok := strings.CutPrefix(tail, "bases/"); ok {
			dir, hasSuffix := strings.CutSuffix(baseRest, "/manifest.pb")
			if !hasSuffix {
				return ObjectKey{}, errors.New("backup object key: unrecognized format")
			}
			lsnStr, genStr, ok := strings.Cut(dir, "-")
			if !ok || len(lsnStr) != 20 || len(genStr) != 10 {
				return ObjectKey{}, errors.New("backup object key: invalid base manifest path")
			}
			lsn, ok := parseFixedUint(lsnStr)
			if !ok {
				return ObjectKey{}, errors.New("backup object key: invalid base checkpoint LSN")
			}
			gen, ok := parseFixedUint(genStr)
			if !ok || gen > uint64(MaxBaseGen) {
				return ObjectKey{}, errors.New("backup object key: invalid base generation")
			}
			return BaseManifestKey(shard, logentry.LSN(lsn), BaseGen(gen))
		}
		if walRest, ok := strings.CutPrefix(tail, "wal/"); ok {
			span, hasSuffix := strings.CutSuffix(walRest, ".wal")
			if !hasSuffix {
				return ObjectKey{}, errors.New("backup object key: unrecognized format")
			}
			firstStr, lastStr, ok := strings.Cut(span, "-")
			if !ok || len(firstStr) != 20 || len(lastStr) != 20 {
				return ObjectKey{}, errors.New("backup object key: invalid WAL segment path")
			}
			firstLSN, ok := parseFixedUint(firstStr)
			if !ok {
				return ObjectKey{}, errors.New("backup object key: invalid WAL first LSN")
			}
			lastLSN, ok := parseFixedUint(lastStr)
			if !ok {
				return ObjectKey{}, errors.New("backup object key: invalid WAL last LSN")
			}
			return WalSegmentKey(shard, logentry.LSN(firstLSN), logentry.LSN(lastLSN))
		}
	}
	return ObjectKey{}, errors.New("backup object key: unrecognized format")
}

func parseFixedUint(s string) (uint64, bool) {
	var val uint64
	for i := range len(s) {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if val > (math.MaxUint64-d)/10 {
			return 0, false
		}
		val = val*10 + d
	}
	return val, true
}

func decodeLowerHex32(s string) ([32]byte, bool) {
	var out [32]byte
	if len(s) != 64 {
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
