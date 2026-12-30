package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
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

// envelope returns a reader of the enveloped object for path in held. It reads
// the file a second time and fails before the last byte unless the bytes match
// the checksums in h.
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
	baseFileSinglePut       struct{ hashed hashedBaseFile }
	baseFileMultipartStart  struct{ hashed hashedBaseFile }
	baseFileMultipartUpload struct {
		hashed   hashedBaseFile
		upload   objstore.MultipartUpload
		envelope io.Reader
		part     opt.Val[[]byte]
		nextPart int32
		parts    []objstore.CompletedPart
	}
)

func (baseFileUnhashed) isBaseFilePhase()        {}
func (baseFileSinglePut) isBaseFilePhase()       {}
func (baseFileMultipartStart) isBaseFilePhase()  {}
func (baseFileMultipartUpload) isBaseFilePhase() {}

type activeBaseFile struct {
	file  CheckpointFile
	phase baseFilePhase
}

type preparedManifest struct {
	key     backupfmt.ObjectKey
	payload []byte
	walFrom backupfmt.Place
}

// sending returns the key of the object currently being uploaded, if any.
func (a *baseUploadState) sending() (backupfmt.ObjectKey, bool) {
	if a == nil || a.curFile == nil {
		return backupfmt.ObjectKey{}, false
	}
	switch p := a.curFile.phase.(type) {
	case baseFileSinglePut:
		return p.hashed.objKey, true
	case baseFileMultipartStart:
		return p.hashed.objKey, true
	case baseFileMultipartUpload:
		return p.hashed.objKey, true
	}
	return backupfmt.ObjectKey{}, false
}

type baseUploadState struct {
	shard ids.ShardID
	// sent maps SHA-256 digests to object keys reused from the immediately
	// preceding state's base of the same shard.
	sent             map[[32]byte]backupfmt.ObjectKey
	cut              baseCut
	held             HeldCheckpoint
	files            []CheckpointFile
	manifestFiles    []backupfmt.BaseFile
	fileIdx          int
	curFile          *activeBaseFile
	lastProgressMono clock.Mono
	heldFaultFired   bool
	// manifest keeps the encoded payload and walFrom with its allocated key
	// so retries after shard map epoch changes send identical bytes.
	manifest        opt.Val[preparedManifest]
	postCutWALBytes int64
}

// stepBase uploads the files of one checkpoint and then its manifest. Nothing
// becomes visible to readers until a commit names the manifest.
func (s *Shipper) stepBase(ctx context.Context) (bool, error) {
	b := s.base
	if b == nil {
		if len(s.baseQueue) == 0 {
			return false, nil
		}
		if s.host.IsDiskFull() {
			return false, errBaseDeferredDiskFull
		}
		shard := s.baseQueue[0]
		now := s.now()
		cut := baseCut(now)
		held, err := s.host.HoldShardCheckpoint(ctx, shard)
		if err != nil {
			return false, err
		}
		s.baseQueue = s.baseQueue[1:]
		sent, err := s.sentFiles(ctx, shard)
		if err != nil {
			return false, errors.Join(err, held.Close())
		}
		b = &baseUploadState{
			sent:             sent,
			shard:            shard,
			cut:              cut,
			held:             held,
			files:            held.Files(),
			lastProgressMono: s.now().mono,
		}
		s.base = b
		if testport.Enabled {
			testport.Stall(testport.Network, testport.BackupBaseHold)
		}
		return true, nil
	}
	if s.host.IsDiskFull() {
		s.baseQueue = append(s.baseQueue, b.shard)
		return false, errors.Join(errBaseDeferredDiskFull, s.releaseBase())
	}
	if s.now().mono.Sub(b.lastProgressMono) >= s.watchdogTimeout {
		return false, errors.Join(fmt.Errorf("backup base checkpoint for shard %q aborted after %s without byte progress", b.shard, s.watchdogTimeout), s.releaseBase())
	}
	if b.fileIdx >= len(b.files) {
		return true, s.completeBase(ctx, b)
	}
	return s.stepBaseFile(ctx, b)
}

// walFrom returns the first commit place that can carry an entry of shard
// after lsn.
func (s *Shipper) walFrom(ctx context.Context, shard ids.ShardID, lsn logentry.LSN) (backupfmt.Place, error) {
	h, err := s.led.History()
	if err != nil {
		return backupfmt.Place{}, err
	}
	hist := h.Segments[0].History
	made, _ := s.led.Made()
	lo, hi := h.Segments[0].First, made+1
	if before, ok := baseOf(s.led.State(), shard).Get(); ok && before.WalFrom.History == hist.Index {
		lo = max(lo, before.WalFrom.Seq)
	}
	for s.ends[shard] > lsn && lo < hi {
		mid := lo + (hi-lo)/2
		cOpt, err := ledger.ReadCommit(ctx, s.store, h.Destination, hist, mid)
		if err != nil {
			return backupfmt.Place{}, err
		}
		c, ok := cOpt.Get()
		if !ok {
			key, kerr := backupfmt.CommitKey(h.Destination, hist, mid)
			if kerr != nil {
				return backupfmt.Place{}, errors.Join(kerr, objstore.ErrNotFound)
			}
			return backupfmt.Place{}, fmt.Errorf("%s: %w", key.IdentName(), objstore.ErrNotFound)
		}
		if slices.ContainsFunc(c.Commit.Ends, func(e backupfmt.ShardEnd) bool {
			return e.ShardID == shard && e.LSN > lsn
		}) {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return backupfmt.Place{History: hist.Index, Seq: hi}, nil
}

// sentFiles returns object keys reused from the immediately preceding state's
// base of shard. Older bases are never reused so file lifetimes stay
// contiguous.
func (s *Shipper) sentFiles(ctx context.Context, shard ids.ShardID) (map[[32]byte]backupfmt.ObjectKey, error) {
	before, ok := baseOf(s.led.State(), shard).Get()
	if !ok {
		return nil, nil
	}
	h, err := s.led.History()
	if err != nil {
		return nil, err
	}
	mOpt, err := ledger.ReadBaseManifest(ctx, s.store, h.Destination, before.Manifest)
	if err != nil {
		if _, isFormat := errors.AsType[*ledger.FormatError](err); isFormat {
			return nil, nil
		}
		return nil, err
	}
	m, ok := mOpt.Get()
	if !ok {
		return nil, nil
	}
	out := map[[32]byte]backupfmt.ObjectKey{}
	for _, f := range m.Files {
		if key, hasKey := f.Object.Get(); hasKey {
			out[f.SHA256] = key
		}
	}
	return out, nil
}

func (s *Shipper) stepBaseFile(ctx context.Context, b *baseUploadState) (bool, error) {
	if b.curFile == nil {
		b.curFile = &activeBaseFile{file: b.files[b.fileIdx], phase: baseFileUnhashed{}}
	}
	cf := b.curFile
	switch p := cf.phase.(type) {
	case baseFileUnhashed:
		sums, err := b.held.Check(cf.file.Path, ctx.Err)
		if err != nil {
			return false, errors.Join(fmt.Errorf("check held checkpoint file %s: %w", cf.file.Path, err), s.releaseBase())
		}
		id, ok := s.ownDBID().Get()
		if !ok {
			return false, errors.New("upload backup base file: database ID is unset")
		}
		hdr, err := backupfmt.EncodeEnvelopeHeader(id)
		if err != nil {
			return false, err
		}
		hashed := hashedBaseFile{
			sums:      sums,
			header:    hdr,
			totalSize: backupfmt.EnvelopeHeaderSize + cf.file.Size + backupfmt.EnvelopeTrailerSize,
		}
		if key, reused := b.sent[sums.SHA256]; reused {
			hashed.objKey = key
			s.finishBaseFile(b, cf, hashed)
			return true, nil
		}
		key, err := s.led.NewFile(b.shard, sums.SHA256)
		if err != nil {
			return false, err
		}
		hashed.objKey = key
		if hashed.totalSize > objstore.MinMultipartPartSize {
			cf.phase = baseFileMultipartStart{hashed: hashed}
		} else {
			cf.phase = baseFileSinglePut{hashed: hashed}
		}
		return true, nil

	case baseFileSinglePut:
		r, err := p.hashed.envelope(b.held, cf.file.Path)
		if err != nil {
			return false, errors.Join(err, s.releaseBase())
		}
		env := make([]byte, p.hashed.totalSize)
		if _, err := io.ReadFull(r, env); err != nil {
			return false, errors.Join(fmt.Errorf("read held checkpoint file %s: %w", cf.file.Path, err), s.releaseBase())
		}
		if err := s.store.PutExclusive(ctx, p.hashed.objKey, env); err != nil && !errors.Is(err, objstore.ErrAlreadyExists) {
			return true, err
		}
		s.finishBaseFile(b, cf, p.hashed)
		return true, nil

	case baseFileMultipartStart:
		r, err := p.hashed.envelope(b.held, cf.file.Path)
		if err != nil {
			return false, errors.Join(err, s.releaseBase())
		}
		started, err := s.store.StartMultipart(ctx, p.hashed.objKey, p.hashed.totalSize)
		if err != nil {
			return true, err
		}
		cf.phase = baseFileMultipartUpload{hashed: p.hashed, upload: started, envelope: r, nextPart: 1}
		return true, nil

	case baseFileMultipartUpload:
		return s.stepBaseMultipartUpload(ctx, b, cf, p)

	default:
		return false, fmt.Errorf("unexpected backup base file phase %T", p)
	}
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
			return false, errors.Join(fmt.Errorf("read held checkpoint file %s part %d: %w", cf.file.Path, mp.nextPart, err), s.releaseBase())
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
	b.lastProgressMono = s.now().mono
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
		Object: opt.Some(hashed.objKey),
	})
	b.curFile = nil
	b.fileIdx++
	b.lastProgressMono = s.now().mono
	s.fireHook(hookAfterBaseFileUpload, b.shard, hashed.objKey)
}

func (s *Shipper) completeBase(ctx context.Context, b *baseUploadState) error {
	id, ok := s.ownDBID().Get()
	if !ok {
		return errors.New("complete backup base manifest: database ID is unset")
	}
	lsn := b.held.LSN()
	var cutTime time.Time
	if s, ok := b.held.LeaderTime().Get(); ok && lsn != 0 {
		cutTime = s.Time()
	} else {
		cutTime = b.cut.wall
	}
	prep, ready := b.manifest.Get()
	if !ready {
		payload, err := backupfmt.EncodeBaseManifest(backupfmt.BaseManifest{
			Version:        backupfmt.ManifestVersion,
			DatabaseID:     id,
			ShardID:        b.shard,
			CheckpointLSN:  lsn,
			CutTime:        backupfmt.UnixNanos(cutTime.UnixNano()),
			CatalogVersion: ids.CatalogVersion(b.held.CatalogVersion()),
			ShardMapEpoch:  s.host.ShardMapEpoch(),
			Files:          b.manifestFiles,
		})
		if err != nil {
			return errors.Join(err, s.releaseBase())
		}
		from, err := s.walFrom(ctx, b.shard, lsn)
		if err != nil {
			return err
		}
		key, err := s.led.NewFile(b.shard, sha256.Sum256(payload))
		if err != nil {
			return err
		}
		prep = preparedManifest{key: key, payload: payload, walFrom: from}
		b.manifest = opt.Some(prep)
	}
	s.fireHook(hookBeforeBaseManifestWrite, b.shard, prep.key)
	if err := s.put(ctx, prep.key, prep.payload); err != nil {
		return err
	}
	var live int64
	for _, f := range b.manifestFiles {
		live += int64(f.Size)
	}
	now := s.now()
	s.uploaded = append(s.uploaded, &uploadedBase{
		base: backupfmt.ShardBase{
			ShardID:       b.shard,
			CheckpointLSN: lsn,
			CutTime:       backupfmt.UnixNanos(cutTime.UnixNano()),
			Manifest:      prep.key,
			LiveBytes:     uint64(live),
			WalFrom:       prep.walFrom,
			TakenAt:       backupfmt.UnixNanos(b.cut.wall.UnixNano()),
		},
		postCutWALBytes: b.postCutWALBytes,
	})
	s.lastBase[b.shard] = baseRecord{
		cut:       b.cut,
		uploaded:  now.mono,
		liveBytes: live,
	}
	s.nextWAL = now.mono
	s.noteSuccess(ctx, subsysBase)
	return s.releaseBase()
}
