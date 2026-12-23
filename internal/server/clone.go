package server

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/server/internal/session"
)

const cloneSendTimeout = 60 * time.Second

// errStopsClone ends an active online Clone stream when SIGTERM begins.
var errStopsClone = dberr.New(reasons.LeaderUnavailable, "the server is stopping, so it ends the stream of Clone; retry against another node")

// Clone streams a causally consistent physical clone of the running node.
// Authentication requires a tenant-unbound admin credential (no audit event is
// emitted). Active streams are registered with session.Registry and conns so
// credential revocation, expiry, and SIGTERM terminate them promptly.
func (s *databaseService) Clone(ctx context.Context, _ *osmiav1.CloneRequest, stream osmiav1connect.DatabaseServiceCloneServerStream) error {
	ctx, cs, stopped, derr := s.conns.AttachClone(ctx, errStopsClone)
	defer cs.Cancel(nil)
	if derr != nil {
		return s.d.Halt.Stop(ctx, derr)
	}
	lpOpt, err := s.livePrincipal(ctx)
	if err != nil {
		return err
	}
	if lp, ok := lpOpt.Get(); ok {
		if _, err := auth.AuthorizeClone(lp); err != nil {
			return s.recordIfAuthFailure(err)
		}
	} else {
		_ = internalcap.MintLoopbackClone()
	}
	unreg, err := s.registerStream(ctx, session.StreamClone, cs, nil, func(lp auth.LivePrincipal) error {
		_, rerr := auth.AuthorizeClone(lp)
		return rerr
	})
	if err != nil {
		return err
	}
	defer func() { unreg() }()

	src, err := s.gate.CloneSource()
	if err != nil {
		return err
	}
	if isClosed(stopped) {
		return errStopsClone
	}
	err = src.StreamClone(ctx, func(msg *osmiav1.CloneResponse) error {
		sent, serr := s.sendOnStreamWithTimeout(ctx, cs, cloneSendTimeout, func() error {
			return stream.Send(msg)
		})
		if !sent {
			return serr
		}
		if serr != nil {
			if s.d.Halt.Stopping() {
				return serr
			}
			if cause := s.evictErr(cs); cause != nil {
				return cause
			}
			if isClosed(stopped) {
				return errStopsClone
			}
			if isWriteTimeout(serr) {
				return dberr.New(reasons.DeadlineExceeded, "clone stream aborted because send made no progress before the write timeout")
			}
			return serr
		}
		return nil
	})
	if err != nil {
		if s.d.Halt.Stopping() {
			return err
		}
		if cause := s.evictErr(cs); cause != nil {
			return cause
		}
		if isClosed(stopped) {
			return errStopsClone
		}
		if _, isDBErr := errors.AsType[*dberr.Error](err); !isDBErr {
			if cause := context.Cause(ctx); cause != nil {
				return s.recordIfAuthFailure(cause)
			}
		}
		return s.recordIfAuthFailure(err)
	}
	return nil
}

func isWriteTimeout(err error) bool {
	if ne, ok := errors.AsType[net.Error](err); ok && ne.Timeout() {
		return true
	}
	return false
}
