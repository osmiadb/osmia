package backup

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

type activeBaseFile struct {
	file          CheckpointFile
	objKey        backupfmt.ObjectKey
	digest        [32]byte
	crc32c        uint32
	hashed        bool
	checkedExists bool
	existsRemote  bool
	isMultipart   bool
	upload        opt.Val[objstore.MultipartUpload]
	header        [backupfmt.EnvelopeHeaderSize]byte
	trailer       [backupfmt.EnvelopeTrailerSize]byte
	totalSize     int64
	nextPart      int32
	parts         []objstore.CompletedPart
	bytesSent     int64
}

type baseUploadState struct {
	shard                ids.ShardID
	gen                  backupfmt.BaseGen
	held                 HeldCheckpoint
	files                []CheckpointFile
	fileIdx              int
	manifestFiles        []backupfmt.BaseFile
	hashes               map[[32]byte]struct{}
	curFile              *activeBaseFile
	lastProgressMono     time.Time
	heldFaultFired       bool
	advanceShippedOnDone bool
}

func (s *Shipper) stepBase(ctx context.Context) (bool, error) {
	myID, err := s.resolveDBID()
	if err != nil {
		return false, err
	}
	s.mu.Lock()
	b := s.activeBase
	s.mu.Unlock()

	if b == nil {
		s.mu.Lock()
		if len(s.baseQueue) == 0 {
			s.mu.Unlock()
			return false, nil
		}
		shard := s.baseQueue[0]
		s.baseQueue = s.baseQueue[1:]
		_, advanceOnDone := s.baseDueLocked(shard, s.clk.Now(), clock.Monotonic())
		s.mu.Unlock()

		if s.host.IsDiskFull() {
			s.mu.Lock()
			s.enqueueBaseLocked(shard)
			s.mu.Unlock()
			return false, errors.New("backup base checkpoint deferred during DISK_FULL")
		}
		held, err := s.host.HoldShardCheckpoint(ctx, shard)
		if err != nil {
			s.mu.Lock()
			s.enqueueBaseLocked(shard)
			s.mu.Unlock()
			return false, err
		}
		s.mu.Lock()
		gen := s.nextGen[shard]
		s.nextGen[shard] = gen + 1
		b = &baseUploadState{
			shard:                shard,
			gen:                  gen,
			held:                 held,
			files:                held.Files(),
			hashes:               map[[32]byte]struct{}{},
			lastProgressMono:     clock.Monotonic(),
			advanceShippedOnDone: advanceOnDone,
		}
		s.activeBase = b
		s.mu.Unlock()
		return true, nil
	}

	if s.host.IsDiskFull() {
		aerr := s.abandonBase(ctx, b)
		return false, errors.Join(errors.New("backup base checkpoint aborted due to DISK_FULL"), aerr)
	}
	if clock.Monotonic().Sub(b.lastProgressMono) >= s.watchdogTimeout {
		aerr := s.abandonBase(ctx, b)
		return false, errors.Join(fmt.Errorf("backup base checkpoint for shard %q aborted after %s without byte progress", b.shard, s.watchdogTimeout), aerr)
	}

	if b.fileIdx >= len(b.files) {
		return false, s.completeBase(ctx, myID, b)
	}

	return s.stepBaseFile(ctx, myID, b)
}

func (s *Shipper) stepBaseFile(ctx context.Context, myID ids.DatabaseID, b *baseUploadState) (bool, error) {
	if b.curFile == nil {
		b.curFile = &activeBaseFile{
			file: b.files[b.fileIdx],
		}
	}
	cf := b.curFile

	if !cf.hashed {
		digest, crc, err := hashHeldFile(b.held, cf.file)
		if err != nil {
			aerr := s.abandonBase(ctx, b)
			return false, errors.Join(err, aerr)
		}
		objKey, err := backupfmt.ObjectBlobKey(b.shard, digest)
		if err != nil {
			aerr := s.abandonBase(ctx, b)
			return false, errors.Join(err, aerr)
		}
		hdr, err := backupfmt.EncodeEnvelopeHeader(myID)
		if err != nil {
			aerr := s.abandonBase(ctx, b)
			return false, errors.Join(err, aerr)
		}
		cf.digest = digest
		cf.crc32c = crc
		cf.objKey = objKey
		cf.header = hdr
		binary.LittleEndian.PutUint32(cf.trailer[:], crc)
		cf.totalSize = backupfmt.EnvelopeHeaderSize + cf.file.Size + backupfmt.EnvelopeTrailerSize
		cf.hashed = true

		// Register digest in inFlightHashes BEFORE checking existence remotely,
		// so GC never deletes an existing object that this base will reference.
		s.mu.Lock()
		if _, seen := b.hashes[digest]; !seen {
			b.hashes[digest] = struct{}{}
			s.addInFlightLocked(digest)
		}
		s.mu.Unlock()
	}

	if !cf.checkedExists {
		_, err := s.store.GetRange(ctx, cf.objKey, 0, 0)
		switch {
		case err == nil:
			cf.checkedExists = true
			cf.existsRemote = true
		case errors.Is(err, objstore.ErrNotFound):
			cf.checkedExists = true
			cf.existsRemote = false
		default:
			return true, err
		}
		s.fireHook(hookAfterBaseExistenceCheck, b.shard, cf.objKey)
		if cf.existsRemote {
			b.manifestFiles = append(b.manifestFiles, backupfmt.BaseFile{
				Path:   cf.file.Path,
				SHA256: cf.digest,
				Size:   uint64(cf.file.Size),
				CRC32C: cf.crc32c,
			})
			b.curFile = nil
			b.fileIdx++
			b.lastProgressMono = clock.Monotonic()
			return true, nil
		}
		cf.isMultipart = cf.totalSize > objstore.MinMultipartPartSize
		return true, nil
	}

	if !cf.isMultipart {
		sr, err := b.held.Open(cf.file.Path)
		if err != nil {
			aerr := s.abandonBase(ctx, b)
			return false, errors.Join(err, aerr)
		}
		payload := make([]byte, cf.file.Size)
		if _, err := io.ReadFull(sr, payload); err != nil {
			aerr := s.abandonBase(ctx, b)
			return false, errors.Join(fmt.Errorf("read held checkpoint file %s: %w", cf.file.Path, err), aerr)
		}
		env, err := backupfmt.EncodeEnvelope(myID, payload)
		if err != nil {
			aerr := s.abandonBase(ctx, b)
			return false, errors.Join(err, aerr)
		}
		if err := s.store.Put(ctx, cf.objKey, env); err != nil {
			return true, err
		}
		b.manifestFiles = append(b.manifestFiles, backupfmt.BaseFile{
			Path:   cf.file.Path,
			SHA256: cf.digest,
			Size:   uint64(cf.file.Size),
			CRC32C: cf.crc32c,
		})
		b.curFile = nil
		b.fileIdx++
		b.lastProgressMono = clock.Monotonic()
		return true, nil
	}

	up, hasUpload := cf.upload.Get()
	if !hasUpload {
		started, err := s.store.StartMultipart(ctx, cf.objKey, cf.totalSize)
		if err != nil {
			return true, err
		}
		cf.upload = opt.Some(started)
		cf.nextPart = 1
		cf.bytesSent = 0
		up = started
	}

	partOffset := int64(cf.nextPart-1) * up.PartSize
	if partOffset >= cf.totalSize {
		if err := s.store.CompleteMultipart(ctx, up, cf.parts); err != nil {
			return true, err
		}
		b.manifestFiles = append(b.manifestFiles, backupfmt.BaseFile{
			Path:   cf.file.Path,
			SHA256: cf.digest,
			Size:   uint64(cf.file.Size),
			CRC32C: cf.crc32c,
		})
		b.curFile = nil
		b.fileIdx++
		b.lastProgressMono = clock.Monotonic()
		return true, nil
	}

	partLen := min(up.PartSize, cf.totalSize-partOffset)
	sr, err := b.held.Open(cf.file.Path)
	if err != nil {
		aerr := s.abandonBase(ctx, b)
		return false, errors.Join(err, aerr)
	}
	partBuf, err := readVirtualEnvelopeSlice(cf.header, sr, cf.file.Size, cf.trailer, partOffset, partLen)
	if err != nil {
		aerr := s.abandonBase(ctx, b)
		return false, errors.Join(fmt.Errorf("read held checkpoint file %s part %d: %w", cf.file.Path, cf.nextPart, err), aerr)
	}
	completed, err := s.store.UploadPart(ctx, up, cf.nextPart, partBuf)
	if err != nil {
		return true, err
	}
	cf.parts = append(cf.parts, completed)
	cf.nextPart++
	cf.bytesSent += partLen
	b.lastProgressMono = clock.Monotonic()
	if testport.Enabled && !b.heldFaultFired {
		b.heldFaultFired = true
		testport.Stall(testport.Network, testport.BackupBaseUploadHold)
	}
	return true, nil
}

func (s *Shipper) completeBase(ctx context.Context, myID ids.DatabaseID, b *baseUploadState) error {
	manifestKey, err := backupfmt.BaseManifestKey(b.shard, b.held.LSN(), b.gen)
	if err != nil {
		aerr := s.abandonBase(ctx, b)
		return errors.Join(err, aerr)
	}
	s.fireHook(hookBeforeBaseManifestWrite, b.shard, manifestKey)

	cutTime := b.held.LeaderTime().UTC()
	if b.held.LSN() == 0 || cutTime.IsZero() {
		cutTime = s.clk.Now().UTC()
	}
	manifest := backupfmt.BaseManifest{
		Version:        backupfmt.ManifestVersion,
		DatabaseID:     myID,
		ShardID:        b.shard,
		CheckpointLSN:  b.held.LSN(),
		Generation:     b.gen,
		CutTime:        backupfmt.UnixNanos(cutTime.UnixNano()),
		CatalogVersion: ids.CatalogVersion(b.held.CatalogVersion()),
		ShardMapEpoch:  s.host.ShardMapEpoch(),
		Files:          b.manifestFiles,
	}
	payload, err := backupfmt.EncodeBaseManifest(manifest)
	if err != nil {
		aerr := s.abandonBase(ctx, b)
		return errors.Join(err, aerr)
	}
	env, err := backupfmt.EncodeEnvelope(myID, payload)
	if err != nil {
		aerr := s.abandonBase(ctx, b)
		return errors.Join(err, aerr)
	}
	if err := s.store.Put(ctx, manifestKey, env); err != nil {
		return err
	}

	var totalBytes int64
	for _, f := range b.manifestFiles {
		totalBytes += int64(f.Size)
	}
	mono := clock.Monotonic()
	s.mu.Lock()
	// Add every new manifest hash to the active GC reference set BEFORE
	// removing them from inFlightHashes so GC can never observe a gap.
	if refs := s.gcActiveRefs[b.shard]; refs != nil {
		for h := range b.hashes {
			refs[h] = struct{}{}
		}
	}
	s.releaseInFlightLocked(b.hashes)
	s.lastBaseCutWall[b.shard] = cutTime
	s.lastBaseCutMono[b.shard] = mono
	s.lastBaseLSN[b.shard] = b.held.LSN()
	s.lastLiveBaseBytes[b.shard] = totalBytes
	s.shippedWALBytesSinceBase[b.shard] = 0
	s.pendingBaseChecked[b.shard] = true
	if b.advanceShippedOnDone {
		if b.held.LSN() > s.shippedLSN[b.shard] {
			s.shippedLSN[b.shard] = b.held.LSN()
		}
		s.forceBaseAdvance[b.shard] = false
	}
	s.hasAnyBase[b.shard] = true
	s.gcDue = true
	s.activeBase = nil
	s.mu.Unlock()

	cerr := b.held.Close()
	s.noteSuccess(ctx)
	return cerr
}

func (s *Shipper) abandonBase(ctx context.Context, b *baseUploadState) error {
	var err error
	if b.curFile != nil {
		if up, ok := b.curFile.upload.Get(); ok {
			if aerr := s.store.AbortIncomplete(ctx, objstore.IncompleteUpload{
				Key:      up.Key,
				UploadID: up.UploadID,
			}); aerr != nil {
				err = errors.Join(err, aerr)
			}
		}
	}
	s.mu.Lock()
	s.releaseInFlightLocked(b.hashes)
	s.activeBase = nil
	s.mu.Unlock()
	if b.held != nil {
		err = errors.Join(err, b.held.Close())
	}
	return err
}

func hashHeldFile(held HeldCheckpoint, f CheckpointFile) ([32]byte, uint32, error) {
	sr, err := held.Open(f.Path)
	if err != nil {
		return [32]byte{}, 0, fmt.Errorf("open held checkpoint file %s: %w", f.Path, err)
	}
	sha := sha256.New()
	crc := crc32.New(crc32cTable)
	mw := io.MultiWriter(sha, crc)
	buf := make([]byte, hashChunkBytes)
	n, err := io.CopyBuffer(mw, sr, buf)
	if err != nil {
		return [32]byte{}, 0, fmt.Errorf("hash held checkpoint file %s: %w", f.Path, err)
	}
	if n != f.Size {
		return [32]byte{}, 0, fmt.Errorf("hash held checkpoint file %s: read %d bytes, want %d", f.Path, n, f.Size)
	}
	var sum [32]byte
	sha.Sum(sum[:0])
	return sum, crc.Sum32(), nil
}

func readVirtualEnvelopeSlice(hdr [backupfmt.EnvelopeHeaderSize]byte, payload *io.SectionReader, payloadSize int64, trailer [backupfmt.EnvelopeTrailerSize]byte, off, length int64) ([]byte, error) {
	out := make([]byte, length)
	dst := 0
	rem := length
	cur := off

	hdrEnd := int64(backupfmt.EnvelopeHeaderSize)
	if cur < hdrEnd && rem > 0 {
		take := min(hdrEnd-cur, rem)
		copy(out[dst:dst+int(take)], hdr[cur:cur+take])
		cur += take
		dst += int(take)
		rem -= take
	}

	payloadEnd := hdrEnd + payloadSize
	if cur >= hdrEnd && cur < payloadEnd && rem > 0 {
		take := min(payloadEnd-cur, rem)
		n, err := payload.ReadAt(out[dst:dst+int(take)], cur-hdrEnd)
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		if int64(n) != take {
			return nil, fmt.Errorf("short read at payload offset %d: got %d, want %d", cur-hdrEnd, n, take)
		}
		cur += take
		dst += int(take)
		rem -= take
	}

	if cur >= payloadEnd && rem > 0 {
		tOff := cur - payloadEnd
		take := min(int64(backupfmt.EnvelopeTrailerSize)-tOff, rem)
		copy(out[dst:dst+int(take)], trailer[tOff:tOff+take])
		rem -= take
	}

	if rem != 0 {
		return nil, fmt.Errorf("virtual envelope slice past end: %d bytes remaining", rem)
	}
	return out, nil
}
