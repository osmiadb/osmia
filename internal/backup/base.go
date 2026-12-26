package backup

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

var errBaseDeferredDiskFull = errors.New("backup base checkpoint deferred during DISK_FULL")

type hashedBaseFile struct {
	objKey    backupfmt.ObjectKey
	sums      statemachine.FileSums
	header    [backupfmt.EnvelopeHeaderSize]byte
	totalSize int64
}

// envelope returns a reader of the object of the file at path of held. It
// reads the file again, and fails before its last byte unless the bytes have
// the checksums of h, so that an object whose reader got every byte holds
// the bytes that Check read.
func (h hashedBaseFile) envelope(held HeldCheckpoint, path string) (io.Reader, error) {
	payload, err := held.Open(path, h.sums)
	if err != nil {
		return nil, fmt.Errorf("open held checkpoint file %s: %w", path, err)
	}
	trailer := binary.LittleEndian.AppendUint32(nil, h.sums.CRC32C)
	return io.MultiReader(bytes.NewReader(h.header[:]), payload, bytes.NewReader(trailer)), nil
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
		hashed hashedBaseFile
		upload objstore.MultipartUpload
		// envelope gives the bytes of the object after part, when part is
		// present. It gives them once, so a part that fails is sent again
		// from part.
		envelope io.Reader
		part     opt.Val[[]byte]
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
	cut                  baseCut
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
		cut := baseCut{wall: s.clk.Now().UTC(), mono: clock.Monotonic()}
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
			cut:                  cut,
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
		sums, err := b.held.Check(cf.file.Path, ctx.Err)
		if err != nil {
			aerr := s.abandonBase(ctx, b)
			return false, errors.Join(fmt.Errorf("check held checkpoint file %s: %w", cf.file.Path, err), aerr)
		}
		digest := sums.SHA256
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
		hashed := hashedBaseFile{
			objKey:    objKey,
			sums:      sums,
			header:    hdr,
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
		r, err := p.hashed.envelope(b.held, cf.file.Path)
		if err != nil {
			aerr := s.abandonBase(ctx, b)
			return false, errors.Join(err, aerr)
		}
		env := make([]byte, p.hashed.totalSize)
		if _, err := io.ReadFull(r, env); err != nil {
			aerr := s.abandonBase(ctx, b)
			return false, errors.Join(fmt.Errorf("read held checkpoint file %s: %w", cf.file.Path, err), aerr)
		}
		if err := s.store.Put(ctx, p.hashed.objKey, env); err != nil {
			return true, err
		}
		s.finishBaseFile(b, cf, p.hashed)
		return true, nil

	case baseFileMultipartStart:
		r, err := p.hashed.envelope(b.held, cf.file.Path)
		if err != nil {
			aerr := s.abandonBase(ctx, b)
			return false, errors.Join(err, aerr)
		}
		started, err := s.store.StartMultipart(ctx, p.hashed.objKey, p.hashed.totalSize)
		if err != nil {
			return true, err
		}
		mp := baseFileMultipartUpload{
			hashed:   p.hashed,
			upload:   started,
			envelope: r,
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

	part, ok := mp.part.Get()
	if !ok {
		part = make([]byte, min(mp.upload.PartSize, mp.hashed.totalSize-partOffset))
		if _, err := io.ReadFull(mp.envelope, part); err != nil {
			aerr := s.abandonBase(ctx, b)
			return false, errors.Join(fmt.Errorf("read held checkpoint file %s part %d: %w", cf.file.Path, mp.nextPart, err), aerr)
		}
		mp.part = opt.Some(part)
		cf.phase = mp
	}
	completed, err := s.store.UploadPart(ctx, mp.upload, mp.nextPart, part)
	if err != nil {
		return true, err
	}
	mp.parts = append(mp.parts, completed)
	mp.nextPart++
	mp.part = opt.None[[]byte]()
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
		SHA256: hashed.sums.SHA256,
		Size:   uint64(cf.file.Size),
		CRC32C: hashed.sums.CRC32C,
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
		cutTime = b.cut.wall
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
	uploaded := baseUploaded{wall: s.clk.Now().UTC(), mono: clock.Monotonic()}

	var totalBytes int64
	for _, f := range b.manifestFiles {
		totalBytes += int64(f.Size)
	}
	s.mu.Lock()
	// Add every new manifest hash to the active GC reference set BEFORE
	// removing them from inFlightHashes so GC can never observe a gap.
	if refs := s.gcActiveRefs[b.shard]; refs != nil {
		for h := range b.hashes {
			refs[h] = struct{}{}
		}
	}
	s.releaseInFlightLocked(b.hashes)
	// manifest.CutTime is the checkpoint entry's LeaderTime for retention
	// B_anchor selection, so it can differ from b.cut.
	s.lastBase[b.shard] = baseRecord{
		cut:       b.cut,
		uploaded:  uploaded,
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
