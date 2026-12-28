package backup

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/opt"
)

// MarkerError reports a fatal destination marker validation failure that must
// stop server startup with exit code 3.
type MarkerError struct {
	Msg string
	Err error
}

func (e *MarkerError) Error() string { return e.Msg }
func (e *MarkerError) Unwrap() error { return e.Err }

func (s *Shipper) resolveDBID() (ids.DatabaseID, error) {
	s.mu.Lock()
	cur, ok := s.dbID.Get()
	s.mu.Unlock()
	if ok {
		return cur, nil
	}
	id, ok := s.host.DatabaseID().Get()
	if !ok {
		return ids.DatabaseID{}, errors.New("verify backup marker: database ID is not initialized")
	}
	s.mu.Lock()
	s.dbID = opt.Some(id)
	s.mu.Unlock()
	return id, nil
}

// VerifyMarkerAtBoot checks destination ownership before autonomous workers
// start. A foreign database ID, unsupported conditional create, ignored
// If-None-Match: *, or marker read-back mismatch returns *MarkerError (which
// callers map to startup exit code 3). An unreachable destination leaves the
// shipper in markerUnverified, logs backup_failing once, and returns nil.
func (s *Shipper) VerifyMarkerAtBoot(ctx context.Context) error {
	return s.verifyMarkerOnce(ctx, true)
}

func (s *Shipper) verifyMarkerOnce(ctx context.Context, atBoot bool) error {
	myID, err := s.resolveDBID()
	if err != nil {
		return err
	}
	key := backupfmt.MarkerKey()
	existing, err := s.store.Get(ctx, key)
	switch {
	case err == nil:
		return s.checkExistingMarker(ctx, key, myID, existing, atBoot)
	case errors.Is(err, objstore.ErrNotFound):
		return s.claimEmptyMarker(ctx, key, myID, atBoot)
	case errors.Is(err, objstore.ErrUnreachable), errors.Is(err, objstore.ErrBucketNotFound):
		s.noteFailure(ctx, subsysMarker)
		return nil
	default:
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return err
		}
		s.noteFailure(ctx, subsysMarker)
		return nil
	}
}

func (s *Shipper) checkExistingMarker(ctx context.Context, key backupfmt.ObjectKey, myID ids.DatabaseID, data []byte, atBoot bool) error {
	m, err := decodeMarkerEnvelope(data)
	if err != nil {
		msg := fmt.Sprintf("backup destination marker is invalid: %v", err)
		if atBoot {
			return &MarkerError{Msg: msg, Err: err}
		}
		s.noteFailure(ctx, subsysMarker)
		return nil
	}
	if m.DatabaseID != myID {
		return s.rejectForeignMarker(ctx, myID, m.DatabaseID, atBoot)
	}
	// Self-probe even when our own marker already exists so a destination that
	// ignores If-None-Match: * is never accepted on a later boot or retry.
	return s.selfProbeMarker(ctx, key, myID, data, m.CreatedAt, false, atBoot)
}

func (s *Shipper) rejectForeignMarker(ctx context.Context, myID, foreignID ids.DatabaseID, atBoot bool) error {
	s.mu.Lock()
	_, already := s.marker.(markerForeignHalted)
	s.marker = markerForeignHalted{}
	s.mu.Unlock()
	if !already && s.logger != nil {
		s.logger.Log(ctx, events.BackupDestinationInUse(
			dberr.Sprintf("%s", dberr.IdentOf(myID)),
			dberr.Sprintf("%s", dberr.IdentOf(foreignID)),
		))
	}
	if atBoot {
		return &MarkerError{
			Msg: fmt.Sprintf("backup destination is already owned by database %s (this database is %s); configure a different --backup-url", foreignID, myID),
		}
	}
	return nil
}

func (s *Shipper) claimEmptyMarker(ctx context.Context, key backupfmt.ObjectKey, myID ids.DatabaseID, atBoot bool) error {
	createdAt := backupfmt.UnixNanos(s.clk.Now().UTC().UnixNano())
	myBytes, err := encodeMarkerEnvelope(myID, createdAt)
	if err != nil {
		return err
	}
	err = s.store.PutExclusive(ctx, key, myBytes)
	switch {
	case err == nil:
		return s.selfProbeMarker(ctx, key, myID, myBytes, createdAt, true, atBoot)
	case errors.Is(err, objstore.ErrAlreadyExists), errors.Is(err, objstore.ErrConflict):
		got, gerr := s.store.Get(ctx, key)
		if gerr != nil {
			s.noteFailure(ctx, subsysMarker)
			return nil
		}
		return s.checkExistingMarker(ctx, key, myID, got, atBoot)
	case errors.Is(err, objstore.ErrConditionalCreateUnsupported):
		if atBoot {
			return &MarkerError{
				Msg: "backup destination does not support conditional create (If-None-Match: *)",
				Err: err,
			}
		}
		s.noteFailure(ctx, subsysMarker)
		return nil
	default:
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return err
		}
		s.noteFailure(ctx, subsysMarker)
		return nil
	}
}

// selfProbeMarker verifies that a second PutExclusive with distinct bytes
// fails with ErrAlreadyExists or ErrConflict. freshlyClaimed controls whether
// cleanup after an ignored conditional create deletes the marker (newly
// claimed) or restores expectedBytes (pre-existing own-DB marker).
func (s *Shipper) selfProbeMarker(ctx context.Context, key backupfmt.ObjectKey, myID ids.DatabaseID, expectedBytes []byte, expectedCreatedAt backupfmt.UnixNanos, freshlyClaimed, atBoot bool) error {
	probeBytes, err := encodeMarkerEnvelope(myID, expectedCreatedAt^1)
	if err != nil {
		return err
	}
	probeErr := s.store.PutExclusive(ctx, key, probeBytes)
	switch {
	case probeErr == nil:
		return s.handleIgnoredConditionalCreate(ctx, key, myID, probeBytes, expectedBytes, freshlyClaimed, atBoot)
	case errors.Is(probeErr, objstore.ErrAlreadyExists), errors.Is(probeErr, objstore.ErrConflict):
		got, gerr := s.store.Get(ctx, key)
		if gerr != nil {
			if ctx.Err() != nil && errors.Is(gerr, ctx.Err()) {
				return gerr
			}
			s.noteFailure(ctx, subsysMarker)
			return nil
		}
		if !bytes.Equal(got, expectedBytes) {
			if m, derr := decodeMarkerEnvelope(got); derr == nil && m.DatabaseID != myID {
				return s.rejectForeignMarker(ctx, myID, m.DatabaseID, atBoot)
			}
			var cleanupErr error
			if bytes.Equal(got, probeBytes) {
				cleanupErr = s.cleanupProbeMarker(ctx, key, myID, expectedBytes, freshlyClaimed)
			}
			if atBoot {
				return &MarkerError{Msg: "backup destination marker read-back did not match written marker", Err: cleanupErr}
			}
			s.noteFailure(ctx, subsysMarker)
			return nil
		}
		s.mu.Lock()
		s.marker = markerVerified{}
		s.mu.Unlock()
		s.noteSuccess(ctx, subsysMarker)
		return nil
	case errors.Is(probeErr, objstore.ErrConditionalCreateUnsupported):
		var derr error
		if freshlyClaimed {
			derr = s.deleteIfOwned(ctx, key, myID)
		}
		if atBoot {
			return &MarkerError{
				Msg: "backup destination does not support conditional create (If-None-Match: *)",
				Err: errors.Join(probeErr, derr),
			}
		}
		s.noteFailure(ctx, subsysMarker)
		return nil
	default:
		if ctx.Err() != nil && errors.Is(probeErr, ctx.Err()) {
			return probeErr
		}
		s.noteFailure(ctx, subsysMarker)
		return nil
	}
}

func (s *Shipper) handleIgnoredConditionalCreate(ctx context.Context, key backupfmt.ObjectKey, myID ids.DatabaseID, probeBytes, expectedBytes []byte, freshlyClaimed, atBoot bool) error {
	var cleanupErr error
	got, gerr := s.store.Get(ctx, key)
	if gerr != nil {
		cleanupErr = gerr
	} else {
		if m, derr := decodeMarkerEnvelope(got); derr == nil && m.DatabaseID != myID {
			return s.rejectForeignMarker(ctx, myID, m.DatabaseID, atBoot)
		}
		if bytes.Equal(got, probeBytes) || bytes.Equal(got, expectedBytes) {
			cleanupErr = s.cleanupProbeMarker(ctx, key, myID, expectedBytes, freshlyClaimed)
		}
	}
	if atBoot {
		return &MarkerError{
			Msg: "backup destination ignored conditional create (If-None-Match: *); refusing to start",
			Err: errors.Join(objstore.ErrConditionalCreateUnsupported, cleanupErr),
		}
	}
	s.noteFailure(ctx, subsysMarker)
	return nil
}

func (s *Shipper) cleanupProbeMarker(ctx context.Context, key backupfmt.ObjectKey, myID ids.DatabaseID, expectedBytes []byte, freshlyClaimed bool) error {
	if freshlyClaimed {
		return s.deleteIfOwned(ctx, key, myID)
	}
	return s.store.Put(ctx, key, expectedBytes)
}

func (s *Shipper) deleteIfOwned(ctx context.Context, key backupfmt.ObjectKey, myID ids.DatabaseID) error {
	hdrBytes, err := s.store.GetRange(ctx, key, 0, backupfmt.EnvelopeHeaderSize)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return nil
		}
		return err
	}
	if len(hdrBytes) < backupfmt.EnvelopeHeaderSize {
		return nil
	}
	hdr, err := backupfmt.DecodeEnvelopeHeader(hdrBytes)
	if err != nil || hdr.DatabaseID != myID {
		return nil
	}
	if err := s.store.Delete(ctx, key); err != nil && !errors.Is(err, objstore.ErrNotFound) {
		return err
	}
	return nil
}

func encodeMarkerEnvelope(dbID ids.DatabaseID, createdAt backupfmt.UnixNanos) ([]byte, error) {
	payload, err := backupfmt.EncodeMarker(backupfmt.Marker{
		DatabaseID: dbID,
		CreatedAt:  createdAt,
	})
	if err != nil {
		return nil, err
	}
	return backupfmt.EncodeEnvelope(dbID, payload)
}

func decodeMarkerEnvelope(data []byte) (backupfmt.Marker, error) {
	hdr, payload, err := backupfmt.DecodeEnvelope(data)
	if err != nil {
		return backupfmt.Marker{}, err
	}
	m, err := backupfmt.DecodeMarker(payload)
	if err != nil {
		return backupfmt.Marker{}, err
	}
	if m.DatabaseID != hdr.DatabaseID {
		return backupfmt.Marker{}, fmt.Errorf("marker database ID %s does not match envelope database ID %s", m.DatabaseID, hdr.DatabaseID)
	}
	return m, nil
}
