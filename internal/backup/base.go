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
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

var errBaseDeferredDiskFull = errors.New("backup base checkpoint deferred during DISK_FULL")

type hashedBaseFile struct {
	objKey    backupfmt.ObjectKey
	digest    [32]byte
	crc32c    uint32
	header    [backupfmt.EnvelopeHeaderSize]byte
	trailer   [backupfmt.EnvelopeTrailerSize]byte
	totalSize int64
}

type baseFilePhase interface {
	isBaseFilePhase()
}

type (
	baseFileUnhashed        struct{}
	baseFileCheckRemote     struct{ hashed hashedBaseFile }
	baseFileSinglePut       struct{ hashed hashedBaseFile }
	baseFileMultipartStart  struct{ hashed hashedBaseFile }
	baseFileMultipartUpload struct {
		hashed   hashedBaseFile
		upload   objstore.MultipartUpload
		nextPart int32
		parts    []objstore.CompletedPart
	}
)

func (baseFileUnhashed) isBaseFilePhase()        {}
func (baseFileCheckRemote) isBaseFilePhase()     {}
func (baseFileSinglePut) isBaseFilePhase()       {}
func (baseFileMultipartStart) isBaseFilePhase()  {}
func (baseFileMultipartUpload) isBaseFilePhase() {}

type activeBaseFile struct {
	file  CheckpointFile
	phase baseFilePhase
}

type preparedManifest struct {
	key backupfmt.ObjectKey
	env []byte
}

type baseUploadState struct {
	shard                ids.ShardID
	gen                  backupfmt.BaseGen
	cutLSN               logentry.LSN
	held                 HeldCheckpoint
	files                []CheckpointFile
	fileIdx              int
	manifestFiles        []backupfmt.BaseFile
	hashes               map[[32]byte]struct{}
	curFile              *activeBaseFile
	lastProgressMono     time.Time
	heldFaultFired       bool
	advanceShippedOnDone bool
	postCutWALBytes      int64
	manifestPutAttempted bool
	prepared             opt.Val[preparedManifest]
}

func (s *Shipper) isActiveUploadLocked(up objstore.IncompleteUpload) bool {
	if s.activeBase == nil || s.activeBase.curFile == nil {
		return false
	}
	switch p := s.activeBase.curFile.phase.(type) {
	case baseFileUnhashed, baseFileCheckRemote, baseFileSinglePut, baseFileMultipartStart:
		return false
	case baseFileMultipartUpload:
		return p.upload.Key == up.Key && p.upload.UploadID == up.UploadID
	default:
		return false
	}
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
			return false, errBaseDeferredDiskFull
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
			cutLSN:               held.LSN(),
			held:                 held,
			files:                held.Files(),
			hashes:               map[[32]byte]struct{}{},
			lastProgressMono:     clock.Monotonic(),
			advanceShippedOnDone: advanceOnDone,
		}
		s.activeBase = b
		s.mu.Unlock()
		if testport.Enabled {
			testport.Stall(testport.Network, testport.BackupBaseHold)
		}
		return true, nil
	}

	if s.host.IsDiskFull() {
		aerr := s.abandonBase(ctx, b)
		s.mu.Lock()
		s.enqueueBaseLocked(b.shard)
		s.mu.Unlock()
		if aerr != nil {
			return false, aerr
		}
		return false, errBaseDeferredDiskFull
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
			file:  b.files[b.fileIdx],
			phase: baseFileUnhashed{},
		}
	}
	cf := b.curFile

	switch p := cf.phase.(type) {
	case baseFileUnhashed:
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
		var trailer [backupfmt.EnvelopeTrailerSize]byte
		binary.LittleEndian.PutUint32(trailer[:], crc)
		hashed := hashedBaseFile{
			objKey:    objKey,
			digest:    digest,
			crc32c:    crc,
			header:    hdr,
			trailer:   trailer,
			totalSize: backupfmt.EnvelopeHeaderSize + cf.file.Size + backupfmt.EnvelopeTrailerSize,
		}
		cf.phase = baseFileCheckRemote{hashed: hashed}

		// Register digest in inFlightHashes BEFORE checking existence remotely,
		// so GC never deletes an existing object that this base will reference.
		s.mu.Lock()
		if _, seen := b.hashes[digest]; !seen {
			b.hashes[digest] = struct{}{}
			s.addInFlightLocked(digest)
		}
		s.mu.Unlock()
		return s.checkBaseFileRemote(ctx, b, cf, hashed)

	case baseFileCheckRemote:
		return s.checkBaseFileRemote(ctx, b, cf, p.hashed)

	case baseFileSinglePut:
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
		if err := s.store.Put(ctx, p.hashed.objKey, env); err != nil {
			return true, err
		}
		s.finishBaseFile(b, cf, p.hashed)
		return true, nil

	case baseFileMultipartStart:
		started, err := s.store.StartMultipart(ctx, p.hashed.objKey, p.hashed.totalSize)
		if err != nil {
			return true, err
		}
		mp := baseFileMultipartUpload{
			hashed:   p.hashed,
			upload:   started,
			nextPart: 1,
		}
		cf.phase = mp
		return s.stepBaseMultipartUpload(ctx, b, cf, mp)

	case baseFileMultipartUpload:
		return s.stepBaseMultipartUpload(ctx, b, cf, p)

	default:
		return false, fmt.Errorf("unexpected backup base file phase %T", p)
	}
}

func (s *Shipper) checkBaseFileRemote(ctx context.Context, b *baseUploadState, cf *activeBaseFile, hashed hashedBaseFile) (bool, error) {
	_, err := s.store.GetRange(ctx, hashed.objKey, 0, 0)
	var existsRemote bool
	switch {
	case err == nil:
		existsRemote = true
	case errors.Is(err, objstore.ErrNotFound):
		existsRemote = false
	default:
		return true, err
	}
	s.fireHook(hookAfterBaseExistenceCheck, b.shard, hashed.objKey)
	if existsRemote {
		s.finishBaseFile(b, cf, hashed)
		return true, nil
	}
	if hashed.totalSize > objstore.MinMultipartPartSize {
		cf.phase = baseFileMultipartStart{hashed: hashed}
	} else {
		cf.phase = baseFileSinglePut{hashed: hashed}
	}
	return true, nil
}

func (s *Shipper) stepBaseMultipartUpload(ctx context.Context, b *baseUploadState, cf *activeBaseFile, mp baseFileMultipartUpload) (bool, error) {
	partOffset := int64(mp.nextPart-1) * mp.upload.PartSize
	if partOffset >= mp.hashed.totalSize {
		if err := s.store.CompleteMultipart(ctx, mp.upload, mp.parts); err != nil {
			return true, err
		}
		s.finishBaseFile(b, cf, mp.hashed)
		return true, nil
	}

	partLen := min(mp.upload.PartSize, mp.hashed.totalSize-partOffset)
	sr, err := b.held.Open(cf.file.Path)
	if err != nil {
		aerr := s.abandonBase(ctx, b)
		return false, errors.Join(err, aerr)
	}
	partBuf, err := readVirtualEnvelopeSlice(mp.hashed.header, sr, cf.file.Size, mp.hashed.trailer, partOffset, partLen)
	if err != nil {
		aerr := s.abandonBase(ctx, b)
		return false, errors.Join(fmt.Errorf("read held checkpoint file %s part %d: %w", cf.file.Path, mp.nextPart, err), aerr)
	}
	completed, err := s.store.UploadPart(ctx, mp.upload, mp.nextPart, partBuf)
	if err != nil {
		return true, err
	}
	mp.parts = append(mp.parts, completed)
	mp.nextPart++
	cf.phase = mp
	b.lastProgressMono = clock.Monotonic()
	if testport.Enabled && !b.heldFaultFired {
		b.heldFaultFired = true
		testport.Stall(testport.Network, testport.BackupBaseUploadHold)
	}
	return true, nil
}

func (s *Shipper) finishBaseFile(b *baseUploadState, cf *activeBaseFile, hashed hashedBaseFile) {
	b.manifestFiles = append(b.manifestFiles, backupfmt.BaseFile{
		Path:   cf.file.Path,
		SHA256: hashed.digest,
		Size:   uint64(cf.file.Size),
		CRC32C: hashed.crc32c,
	})
	b.curFile = nil
	b.fileIdx++
	b.lastProgressMono = clock.Monotonic()
}

func (s *Shipper) prepareBaseManifest(myID ids.DatabaseID, b *baseUploadState) (preparedManifest, error) {
	if pm, ok := b.prepared.Get(); ok {
		return pm, nil
	}
	manifestKey, err := backupfmt.BaseManifestKey(b.shard, b.cutLSN, b.gen)
	if err != nil {
		return preparedManifest{}, err
	}
	cutTime := b.held.LeaderTime().UTC()
	if b.cutLSN == 0 || cutTime.IsZero() {
		cutTime = s.clk.Now().UTC()
	}
	manifest := backupfmt.BaseManifest{
		Version:        backupfmt.ManifestVersion,
		DatabaseID:     myID,
		ShardID:        b.shard,
		CheckpointLSN:  b.cutLSN,
		Generation:     b.gen,
		CutTime:        backupfmt.UnixNanos(cutTime.UnixNano()),
		CatalogVersion: ids.CatalogVersion(b.held.CatalogVersion()),
		ShardMapEpoch:  s.host.ShardMapEpoch(),
		Files:          b.manifestFiles,
	}
	payload, err := backupfmt.EncodeBaseManifest(manifest)
	if err != nil {
		return preparedManifest{}, err
	}
	env, err := backupfmt.EncodeEnvelope(myID, payload)
	if err != nil {
		return preparedManifest{}, err
	}
	pm := preparedManifest{key: manifestKey, env: env}
	b.prepared = opt.Some(pm)
	return pm, nil
}

func (s *Shipper) completeBase(ctx context.Context, myID ids.DatabaseID, b *baseUploadState) error {
	pm, err := s.prepareBaseManifest(myID, b)
	if err != nil {
		aerr := s.abandonBase(ctx, b)
		return errors.Join(err, aerr)
	}
	s.fireHook(hookBeforeBaseManifestWrite, b.shard, pm.key)

	// Mark before Put so an abandon after a lost PUT response resets any
	// running GC pass before it can sweep objects referenced by manifest.pb.
	b.manifestPutAttempted = true
	if err := s.store.Put(ctx, pm.key, pm.env); err != nil {
		return err
	}

	var totalBytes int64
	for _, f := range b.manifestFiles {
		totalBytes += int64(f.Size)
	}
	wallNow := s.clk.Now().UTC()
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
	// Cadence tracks wall/monotonic cut time; manifest.CutTime remains the
	// checkpoint entry's LeaderTime for retention B_anchor selection.
	s.lastBase[b.shard] = baseRecord{
		cutWall:   wallNow,
		cutMono:   mono,
		liveBytes: totalBytes,
	}
	s.shippedWALBytesSinceBase[b.shard] = b.postCutWALBytes
	s.pendingBaseChecked[b.shard] = true
	if b.advanceShippedOnDone {
		if b.cutLSN > s.shippedLSN[b.shard] {
			s.shippedLSN[b.shard] = b.cutLSN
			s.pruneRetainedBasesLocked(b.shard, b.cutLSN)
		}
		s.forceBaseAdvance[b.shard] = false
	}
	s.gcDue = true
	s.activeBase = nil
	s.mu.Unlock()

	cerr := b.held.Close()
	s.noteSuccess(ctx, subsysBase)
	return cerr
}

func (s *Shipper) abandonBase(ctx context.Context, b *baseUploadState) error {
	var err error
	abortFailed := false
	if b.curFile != nil {
		switch p := b.curFile.phase.(type) {
		case baseFileUnhashed, baseFileCheckRemote, baseFileSinglePut, baseFileMultipartStart:
		case baseFileMultipartUpload:
			if aerr := s.store.AbortIncomplete(ctx, objstore.IncompleteUpload{
				Key:      p.upload.Key,
				UploadID: p.upload.UploadID,
			}); aerr != nil && !errors.Is(aerr, objstore.ErrNotFound) {
				abortFailed = true
				err = errors.Join(err, aerr)
			}
		}
	}
	s.mu.Lock()
	if b.manifestPutAttempted {
		// The manifest may have persisted despite an error response; reset any
		// in-progress GC pass so it re-lists manifests before sweeping objects.
		s.activeGC = nil
		clear(s.gcActiveRefs)
		s.gcDue = true
	}
	if abortFailed {
		s.gcDue = true
	}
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
