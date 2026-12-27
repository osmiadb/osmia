// Package archivetest builds deterministic backup destinations directly via
// internal/format/backupfmt for harness reader and restore tests. It never
// imports internal/backup or ledger packages.
package archivetest

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"maps"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// FileSpec describes one base checkpoint file to upload into a destination.
type FileSpec struct {
	Path string
	Data []byte
}

// WALFrameSpec describes one WAL frame to encode into a WAL payload.
type WALFrameSpec struct {
	Meta  backupfmt.WalEntryMeta
	Entry []byte
}

// EncodeWALFrame appends one CRC-32C-checked WAL backup frame to dst.
func EncodeWALFrame(dst []byte, meta backupfmt.WalEntryMeta, entryBytes []byte) ([]byte, error) {
	metaBytes, err := backupfmt.EncodeWalEntryMeta(meta)
	if err != nil {
		return nil, err
	}
	if len(metaBytes) > math.MaxUint32 {
		return nil, fmt.Errorf("encode WAL frame: metadata size %d exceeds uint32", len(metaBytes))
	}
	if len(entryBytes) > math.MaxUint32 {
		return nil, fmt.Errorf("encode WAL frame: entry size %d exceeds uint32", len(entryBytes))
	}
	start := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(metaBytes)))
	dst = append(dst, metaBytes...)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(entryBytes)))
	dst = append(dst, entryBytes...)
	return binary.LittleEndian.AppendUint32(dst, crc32.Checksum(dst[start:], crc32cTable)), nil
}

// EncodeWALFrames encodes frames sequentially into one WAL payload.
func EncodeWALFrames(frames []WALFrameSpec) ([]byte, error) {
	var out []byte
	for _, fr := range frames {
		var err error
		out, err = EncodeWALFrame(out, fr.Meta, fr.Entry)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// MakeDatabaseID returns a deterministic non-zero DatabaseID tagged with seed.
func MakeDatabaseID(seed byte) (ids.DatabaseID, error) {
	var raw [ids.DatabaseIDSize]byte
	raw[0] = 0xd1
	raw[ids.DatabaseIDSize-1] = seed
	return ids.DatabaseIDFromBytes(raw[:])
}

// MakeHistoryID returns a deterministic non-zero HistoryID tagged with seed.
func MakeHistoryID(seed byte) (ids.HistoryID, error) {
	var raw [ids.HistoryIDSize]byte
	raw[0] = 0xa1
	raw[ids.HistoryIDSize-1] = seed
	return ids.HistoryIDFromBytes(raw[:])
}

// MakeDestinationID returns a deterministic non-zero DestinationID tagged with
// seed.
func MakeDestinationID(seed byte) (backupfmt.DestinationID, error) {
	var raw [backupfmt.DestinationIDSize]byte
	raw[0] = 0xb1
	raw[backupfmt.DestinationIDSize-1] = seed
	return backupfmt.DestinationIDFromBytes(raw[:])
}

// Builder assembles an in-memory map of backup destination objects using
// deterministic identifiers and backupfmt codecs.
type Builder struct {
	dbID    ids.DatabaseID
	destID  opt.Val[backupfmt.DestinationID]
	objs    map[string][]byte
	itemSeq uint64
	procSeq uint64
	nonce   uint64
	objSeq  map[objCounterKey]backupfmt.ObjectSeq
}

type objCounterKey struct {
	dest  backupfmt.DestinationID
	hist  backupfmt.HistoryRef
	boot  backupfmt.CommitSeq
	shard ids.ShardID
	isWAL bool
}

// New returns a Builder for dbID.
func New(dbID ids.DatabaseID) *Builder {
	return &Builder{
		dbID:   dbID,
		objs:   map[string][]byte{},
		objSeq: map[objCounterKey]backupfmt.ObjectSeq{},
	}
}

// DBID returns the Builder's database ID.
func (b *Builder) DBID() ids.DatabaseID { return b.dbID }

// DestinationID returns the DestinationID derived from log item 1, if item 1
// has been written.
func (b *Builder) DestinationID() (backupfmt.DestinationID, bool) { return b.destID.Get() }

func (b *Builder) requireDestinationID() (backupfmt.DestinationID, error) {
	destID, ok := b.destID.Get()
	if !ok {
		return backupfmt.DestinationID{}, errors.New("archivetest: destination ID is not set; write log item 1 first")
	}
	return destID, nil
}

// Objects returns a deep copy of all objects written so far.
func (b *Builder) Objects() map[string][]byte {
	out := make(map[string][]byte, len(b.objs))
	for _, k := range slices.Sorted(maps.Keys(b.objs)) {
		out[k] = bytes.Clone(b.objs[k])
	}
	return out
}

// PutRaw stores raw bytes directly at key without framing.
func (b *Builder) PutRaw(key string, data []byte) {
	b.objs[key] = bytes.Clone(data)
}

// Delete removes key from the destination object map.
func (b *Builder) Delete(key string) {
	delete(b.objs, key)
}

// PutEnvelope wraps payload in a backupfmt envelope for b.dbID and stores it
// at key.
func (b *Builder) PutEnvelope(key string, payload []byte) error {
	env, err := backupfmt.EncodeEnvelope(b.dbID, payload)
	if err != nil {
		return err
	}
	b.objs[key] = env
	return nil
}

// NextItemID returns the next deterministic non-zero ItemID.
func (b *Builder) NextItemID() (backupfmt.ItemID, error) {
	b.itemSeq++
	var raw [backupfmt.ItemIDSize]byte
	binary.BigEndian.PutUint64(raw[backupfmt.ItemIDSize-8:], b.itemSeq)
	return backupfmt.ItemIDFromBytes(raw[:])
}

// NextProcessID returns the next deterministic non-zero ProcessID.
func (b *Builder) NextProcessID() (backupfmt.ProcessID, error) {
	b.procSeq++
	var raw [backupfmt.ProcessIDSize]byte
	binary.BigEndian.PutUint64(raw[backupfmt.ProcessIDSize-8:], b.procSeq)
	return backupfmt.ProcessIDFromBytes(raw[:])
}

// NextNonce returns the next deterministic non-zero CommitNonce.
func (b *Builder) NextNonce() (backupfmt.CommitNonce, error) {
	b.nonce++
	var raw [backupfmt.CommitNonceSize]byte
	binary.BigEndian.PutUint64(raw[backupfmt.CommitNonceSize-8:], b.nonce)
	return backupfmt.CommitNonceFromBytes(raw[:])
}

func (b *Builder) nextObjSeq(k objCounterKey) backupfmt.ObjectSeq {
	n := b.objSeq[k] + 1
	b.objSeq[k] = n
	return n
}

// PutLogItem encodes and stores item under log/. Item 1 uses
// backupfmt.FirstItemKey and records the Builder's DestinationID from
// item.ItemID; later items use the recorded DestinationID.
func (b *Builder) PutLogItem(index backupfmt.LogIndex, item backupfmt.Item) (backupfmt.ObjectKey, error) {
	if index == 0 {
		return backupfmt.ObjectKey{}, errors.New("archivetest: log item index is 0")
	}
	if index == 1 {
		payload, err := backupfmt.EncodeLogItem(item)
		if err != nil {
			return backupfmt.ObjectKey{}, err
		}
		key := backupfmt.FirstItemKey()
		if err := b.PutEnvelope(key.String(), payload); err != nil {
			return backupfmt.ObjectKey{}, err
		}
		b.destID = opt.Some(backupfmt.DestinationIDOf(item.ItemID()))
		return key, nil
	}
	destID, err := b.requireDestinationID()
	if err != nil {
		return backupfmt.ObjectKey{}, err
	}
	return b.PutLogItemFor(destID, index, item)
}

// PutLogItemFor encodes and stores item at index under destID without changing
// the Builder's recorded DestinationID. Index must be at least 2.
func (b *Builder) PutLogItemFor(destID backupfmt.DestinationID, index backupfmt.LogIndex, item backupfmt.Item) (backupfmt.ObjectKey, error) {
	if index < 2 {
		return backupfmt.ObjectKey{}, fmt.Errorf("archivetest: log item index %d must be at least 2", index)
	}
	key, err := backupfmt.ItemKey(index, destID)
	if err != nil {
		return backupfmt.ObjectKey{}, err
	}
	payload, err := backupfmt.EncodeLogItem(item)
	if err != nil {
		return backupfmt.ObjectKey{}, err
	}
	if err := b.PutEnvelope(key.String(), payload); err != nil {
		return backupfmt.ObjectKey{}, err
	}
	return key, nil
}

// StartHistory writes a StartItem at index and returns its HistoryRef.
func (b *Builder) StartHistory(
	index backupfmt.LogIndex,
	num ids.HistoryNumber,
	histID ids.HistoryID,
	cut opt.Val[backupfmt.Cut],
	floor opt.Val[backupfmt.Floor],
	writtenAt backupfmt.UnixNanos,
) (backupfmt.HistoryRef, error) {
	itemID, err := b.NextItemID()
	if err != nil {
		return backupfmt.HistoryRef{}, err
	}
	ident, err := ids.NewDatabaseHistory(b.dbID, num, histID)
	if err != nil {
		return backupfmt.HistoryRef{}, err
	}
	ref := backupfmt.HistoryRef{Index: index, ID: histID}
	item := backupfmt.StartItem{
		Version:   backupfmt.LogItemVersion,
		ID:        itemID,
		WrittenAt: writtenAt,
		Identity:  ident,
		Current:   ref,
		Cut:       cut,
		Floor:     floor,
	}
	if _, err := b.PutLogItem(index, item); err != nil {
		return backupfmt.HistoryRef{}, err
	}
	return ref, nil
}

// CloseHistory writes a CloseItem at index.
func (b *Builder) CloseHistory(
	index backupfmt.LogIndex,
	num ids.HistoryNumber,
	current backupfmt.HistoryRef,
	floor backupfmt.Floor,
	retention backupfmt.DurationNanos,
	writtenAt backupfmt.UnixNanos,
) error {
	itemID, err := b.NextItemID()
	if err != nil {
		return err
	}
	ident, err := ids.NewDatabaseHistory(b.dbID, num, current.ID)
	if err != nil {
		return err
	}
	item := backupfmt.CloseItem{
		Version:   backupfmt.LogItemVersion,
		ID:        itemID,
		WrittenAt: writtenAt,
		Identity:  ident,
		Current:   current,
		Floor:     floor,
		Retention: retention,
	}
	_, err = b.PutLogItem(index, item)
	return err
}

// PutBaseFile uploads one content-addressed base file blob under the Builder's
// DestinationID and returns its BaseFile descriptor.
func (b *Builder) PutBaseFile(
	h backupfmt.HistoryRef,
	boot backupfmt.CommitSeq,
	shard ids.ShardID,
	spec FileSpec,
) (backupfmt.BaseFile, error) {
	destID, err := b.requireDestinationID()
	if err != nil {
		return backupfmt.BaseFile{}, err
	}
	return b.PutBaseFileFor(destID, h, boot, shard, spec)
}

// PutBaseFileFor uploads one content-addressed base file blob under destID and
// returns its BaseFile descriptor.
func (b *Builder) PutBaseFileFor(
	destID backupfmt.DestinationID,
	h backupfmt.HistoryRef,
	boot backupfmt.CommitSeq,
	shard ids.ShardID,
	spec FileSpec,
) (backupfmt.BaseFile, error) {
	sum := sha256.Sum256(spec.Data)
	seq := b.nextObjSeq(objCounterKey{dest: destID, hist: h, boot: boot, shard: shard})
	key, err := backupfmt.FileKey(destID, h, boot, shard, seq, sum)
	if err != nil {
		return backupfmt.BaseFile{}, err
	}
	if err := b.PutEnvelope(key.String(), spec.Data); err != nil {
		return backupfmt.BaseFile{}, err
	}
	return backupfmt.BaseFile{
		Path:   spec.Path,
		SHA256: sum,
		Size:   uint64(len(spec.Data)),
		CRC32C: crc32.Checksum(spec.Data, crc32cTable),
		Object: opt.Some(key),
	}, nil
}

// PutBase uploads files and their BaseManifest under the Builder's
// DestinationID and returns the resulting ShardBase.
func (b *Builder) PutBase(
	h backupfmt.HistoryRef,
	boot backupfmt.CommitSeq,
	shard ids.ShardID,
	checkpointLSN logentry.LSN,
	cutTime backupfmt.UnixNanos,
	walFrom backupfmt.Place,
	files []FileSpec,
	takenAt backupfmt.UnixNanos,
) (backupfmt.ShardBase, error) {
	destID, err := b.requireDestinationID()
	if err != nil {
		return backupfmt.ShardBase{}, err
	}
	return b.PutBaseFor(destID, h, boot, shard, checkpointLSN, cutTime, walFrom, files, takenAt)
}

// PutBaseFor uploads files and their BaseManifest under destID and returns the
// resulting ShardBase.
func (b *Builder) PutBaseFor(
	destID backupfmt.DestinationID,
	h backupfmt.HistoryRef,
	boot backupfmt.CommitSeq,
	shard ids.ShardID,
	checkpointLSN logentry.LSN,
	cutTime backupfmt.UnixNanos,
	walFrom backupfmt.Place,
	files []FileSpec,
	takenAt backupfmt.UnixNanos,
) (backupfmt.ShardBase, error) {
	baseFiles := make([]backupfmt.BaseFile, 0, len(files))
	for _, spec := range files {
		bf, err := b.PutBaseFileFor(destID, h, boot, shard, spec)
		if err != nil {
			return backupfmt.ShardBase{}, err
		}
		baseFiles = append(baseFiles, bf)
	}
	return b.PutBaseWithFilesFor(destID, h, boot, shard, checkpointLSN, cutTime, walFrom, baseFiles, takenAt)
}

// PutBaseWithFiles uploads a BaseManifest under the Builder's DestinationID
// referencing baseFiles (which may reuse blobs uploaded earlier or in an
// ancestor history) and returns the resulting ShardBase.
func (b *Builder) PutBaseWithFiles(
	h backupfmt.HistoryRef,
	boot backupfmt.CommitSeq,
	shard ids.ShardID,
	checkpointLSN logentry.LSN,
	cutTime backupfmt.UnixNanos,
	walFrom backupfmt.Place,
	baseFiles []backupfmt.BaseFile,
	takenAt backupfmt.UnixNanos,
) (backupfmt.ShardBase, error) {
	destID, err := b.requireDestinationID()
	if err != nil {
		return backupfmt.ShardBase{}, err
	}
	return b.PutBaseWithFilesFor(destID, h, boot, shard, checkpointLSN, cutTime, walFrom, baseFiles, takenAt)
}

// PutBaseWithFilesFor uploads a BaseManifest under destID referencing
// baseFiles and returns the resulting ShardBase.
func (b *Builder) PutBaseWithFilesFor(
	destID backupfmt.DestinationID,
	h backupfmt.HistoryRef,
	boot backupfmt.CommitSeq,
	shard ids.ShardID,
	checkpointLSN logentry.LSN,
	cutTime backupfmt.UnixNanos,
	walFrom backupfmt.Place,
	baseFiles []backupfmt.BaseFile,
	takenAt backupfmt.UnixNanos,
) (backupfmt.ShardBase, error) {
	var live uint64
	for _, bf := range baseFiles {
		live += bf.Size
	}
	manifest := backupfmt.BaseManifest{
		Version:       backupfmt.ManifestVersion,
		DatabaseID:    b.dbID,
		ShardID:       shard,
		CheckpointLSN: checkpointLSN,
		CutTime:       cutTime,
		Files:         baseFiles,
	}
	payload, err := backupfmt.EncodeBaseManifest(manifest)
	if err != nil {
		return backupfmt.ShardBase{}, err
	}
	sum := sha256.Sum256(payload)
	seq := b.nextObjSeq(objCounterKey{dest: destID, hist: h, boot: boot, shard: shard})
	mKey, err := backupfmt.FileKey(destID, h, boot, shard, seq, sum)
	if err != nil {
		return backupfmt.ShardBase{}, err
	}
	if err := b.PutEnvelope(mKey.String(), payload); err != nil {
		return backupfmt.ShardBase{}, err
	}
	return backupfmt.ShardBase{
		ShardID:       shard,
		CheckpointLSN: checkpointLSN,
		CutTime:       cutTime,
		Manifest:      mKey,
		LiveBytes:     live,
		WalFrom:       walFrom,
		TakenAt:       takenAt,
	}, nil
}

// PutWALObject encodes frames and stores them as an external WAL object under
// the Builder's DestinationID.
func (b *Builder) PutWALObject(
	h backupfmt.HistoryRef,
	commitSeq, boot backupfmt.CommitSeq,
	frames []WALFrameSpec,
) (backupfmt.ObjectKey, error) {
	destID, err := b.requireDestinationID()
	if err != nil {
		return backupfmt.ObjectKey{}, err
	}
	return b.PutWALObjectFor(destID, h, commitSeq, boot, frames)
}

// PutWALObjectFor encodes frames and stores them as an external WAL object
// under destID.
func (b *Builder) PutWALObjectFor(
	destID backupfmt.DestinationID,
	h backupfmt.HistoryRef,
	commitSeq, boot backupfmt.CommitSeq,
	frames []WALFrameSpec,
) (backupfmt.ObjectKey, error) {
	payload, err := EncodeWALFrames(frames)
	if err != nil {
		return backupfmt.ObjectKey{}, err
	}
	sum := sha256.Sum256(payload)
	seq := b.nextObjSeq(objCounterKey{dest: destID, hist: h, boot: boot, isWAL: true})
	key, err := backupfmt.WALKey(destID, h, commitSeq, boot, seq, sum)
	if err != nil {
		return backupfmt.ObjectKey{}, err
	}
	if err := b.PutEnvelope(key.String(), payload); err != nil {
		return backupfmt.ObjectKey{}, err
	}
	return key, nil
}

// PutCommit fills missing Version/BootID/Nonce deterministically, encodes c,
// stores it at CommitKey(destID, h, c.Place.Seq) under the Builder's
// DestinationID, and returns the key and computed CommitID.
func (b *Builder) PutCommit(h backupfmt.HistoryRef, c backupfmt.Commit) (backupfmt.ObjectKey, backupfmt.CommitID, error) {
	destID, err := b.requireDestinationID()
	if err != nil {
		return backupfmt.ObjectKey{}, backupfmt.CommitID{}, err
	}
	return b.PutCommitFor(destID, h, c)
}

// PutCommitFor fills missing Version/BootID/Nonce deterministically, encodes
// c, stores it at CommitKey(destID, h, c.Place.Seq), and returns the key and
// computed CommitID.
func (b *Builder) PutCommitFor(destID backupfmt.DestinationID, h backupfmt.HistoryRef, c backupfmt.Commit) (backupfmt.ObjectKey, backupfmt.CommitID, error) {
	if c.Version == 0 {
		c.Version = backupfmt.CommitVersion
	}
	if c.BootID == (backupfmt.ProcessID{}) {
		pid, err := b.NextProcessID()
		if err != nil {
			return backupfmt.ObjectKey{}, backupfmt.CommitID{}, err
		}
		c.BootID = pid
	}
	if c.Nonce == (backupfmt.CommitNonce{}) {
		nonce, err := b.NextNonce()
		if err != nil {
			return backupfmt.ObjectKey{}, backupfmt.CommitID{}, err
		}
		c.Nonce = nonce
	}
	payload, err := backupfmt.EncodeCommit(c)
	if err != nil {
		return backupfmt.ObjectKey{}, backupfmt.CommitID{}, err
	}
	key, err := backupfmt.CommitKey(destID, h, c.Place.Seq)
	if err != nil {
		return backupfmt.ObjectKey{}, backupfmt.CommitID{}, err
	}
	if err := b.PutEnvelope(key.String(), payload); err != nil {
		return backupfmt.ObjectKey{}, backupfmt.CommitID{}, err
	}
	return key, backupfmt.CommitIDOf(payload), nil
}
