package server

import (
	"context"
	"errors"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/server/internal/session"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// watchSendTimeout bounds a single Watch frame send so a stalled zero-window
// client releases its admission slot and goroutine deterministically.
const watchSendTimeout = 10 * time.Second

// errStopsWatch ends an active Watch stream when SIGTERM begins.
var errStopsWatch = dberr.New(reasons.LeaderUnavailable, "the server is stopping, so it ends the stream of Watch; retry against another node")

// Watch runs a two-phase single-partition Watch stream over gRPC or HTTP/JSON
// Connect streaming. It reserves one of the node-wide 10,000 Watch slots after
// entry auth and SQL syntax checks, validates after_watermark after auth and
// tenant fence checks inside RunWatch, and releases the slot on every exit
// path. Watch emits no x-osmia-catalog-version header and runs unimpeded
// during DISK_FULL.
func (s *databaseService) Watch(ctx context.Context, req *osmiav1.WatchRequest, stream osmiav1connect.DatabaseServiceWatchServerStream) error {
	tag, err := parseRequestTag(req.GetTag(), "WatchRequest")
	if err != nil {
		return err
	}
	fence, err := fenceDigest(req.GetFenceToken(), req.GetTenant(), "WatchRequest")
	if err != nil {
		return err
	}
	ps, err := params(req.GetParams(), dberr.Sprintf("the watch query"))
	if err != nil {
		return err
	}
	l, err := s.gate.Leader()
	if err != nil {
		return err
	}
	ctx, err = withMinCatalogVersion(ctx)
	if err != nil {
		return err
	}
	ctx = queryprocessor.WithRequestTag(ctx, tag)
	tn, lpOpt, err := s.resolveTenantWithScope(ctx, l, req.GetTenant(), "WatchRequest")
	if err != nil {
		return err
	}
	qc, err := s.queryCapFrom(lpOpt, tn)
	if err != nil {
		return err
	}
	if err := queryprocessor.ValidateWatchRequest(tn, req.GetSql(), ps, req.GetPageSize(), req.GetPageToken()); err != nil {
		return err
	}
	watchCtx, ws, stopped, derr := s.conns.AttachWatch(ctx, errStopsWatch)
	defer ws.Cancel(nil)
	if derr != nil {
		return s.d.Halt.Stop(watchCtx, derr)
	}
	if isClosed(stopped) {
		return errStopsWatch
	}
	releaseSlot, err := queryprocessor.ReserveWatchSlot(l)
	if err != nil {
		return err
	}
	defer releaseSlot()

	var regErr error
	err = queryprocessor.RunWatch(watchCtx, l, ps, queryprocessor.WatchRequest{
		Tenant:         tn,
		Fence:          fence,
		SQL:            req.GetSql(),
		PageSize:       req.GetPageSize(),
		PageToken:      req.GetPageToken(),
		AfterWatermark: req.GetAfterWatermark(),
		Cap:            qc,
		CheckLiveAuth: func() (opt.Val[auth.LivePrincipal], error) {
			return s.livePrincipalNoCount(watchCtx)
		},
		EvictErr: ws.EvictErr,
		Evict:    s.evictStream(ws, nil),
		OnRegistered: func(surviving queryprocessor.WatchSurvivingTargets) (func(), error) {
			if cause := ws.EvictErr(); cause != nil {
				return nil, cause
			}
			if isClosed(stopped) {
				return nil, errStopsWatch
			}
			if testport.Enabled && testport.Defect(testport.DefectWatchSkipsPreSendAuthRecheck) {
				return func() {}, nil
			}
			unreg, rerr := s.registerStream(watchCtx, session.StreamWatch, ws, nil, func(lp auth.LivePrincipal) error {
				return queryprocessor.CheckWatchPrincipal(lp, tn, surviving)
			})
			if rerr != nil {
				regErr = rerr
				return nil, rerr
			}
			if cause := ws.EvictErr(); cause != nil {
				unreg()
				return nil, cause
			}
			if isClosed(stopped) {
				unreg()
				return nil, errStopsWatch
			}
			return unreg, nil
		},
		Send: func(frame queryprocessor.WatchFrame) error {
			return s.sendWatchFrame(watchCtx, ws, stopped, stream.Send, frame)
		},
	})
	if err != nil {
		if s.d.Halt.Stopping() {
			return err
		}
		if regErr != nil && errors.Is(err, regErr) {
			return err
		}
		if cause := ws.EvictErr(); cause != nil {
			return s.recordIfAuthFailure(cause)
		}
		if isClosed(stopped) {
			return errStopsWatch
		}
		if _, isDBErr := errors.AsType[*dberr.Error](err); !isDBErr {
			if cause := context.Cause(watchCtx); cause != nil {
				return s.recordIfAuthFailure(cause)
			}
		}
		return s.recordIfAuthFailure(err)
	}
	return nil
}

func (s *databaseService) sendWatchFrame(
	watchCtx context.Context,
	ws *conns.Stream,
	stopped <-chan struct{},
	send func(*osmiav1.WatchResponse) error,
	frame queryprocessor.WatchFrame,
) error {
	msg := &osmiav1.WatchResponse{
		State:     protoWatchState(frame.State),
		Watermark: frame.Watermark,
	}
	sent, serr := s.sendOnStreamWithTimeout(watchCtx, ws, watchSendTimeout, func() error {
		return send(msg)
	})
	if !sent {
		return serr
	}
	if serr != nil {
		if s.d.Halt.Stopping() {
			return serr
		}
		if cause := ws.EvictErr(); cause != nil {
			return cause
		}
		if isClosed(stopped) {
			return errStopsWatch
		}
		if isWriteTimeout(serr) {
			return dberr.New(reasons.DeadlineExceeded, "watch stream aborted because send made no progress before the write timeout")
		}
		return serr
	}
	return nil
}

func protoWatchState(st queryprocessor.WatchFrameState) osmiav1.WatchState {
	switch st {
	case queryprocessor.WatchStateWatching:
		return osmiav1.WatchState_WATCH_STATE_WATCHING
	case queryprocessor.WatchStateHeartbeat:
		return osmiav1.WatchState_WATCH_STATE_HEARTBEAT
	case queryprocessor.WatchStateChanged:
		return osmiav1.WatchState_WATCH_STATE_CHANGED
	}
	return osmiav1.WatchState_WATCH_STATE_UNSPECIFIED
}
