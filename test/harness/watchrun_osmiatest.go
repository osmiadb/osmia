//go:build osmiatest

package harness

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/watermark"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
)

func waitFaultStalled(ctl *control, kind testport.FaultKind, name string) error {
	_, err := ctl.do(controlRequest{Op: "stalled", Kind: string(kind), Name: name, Count: 1})
	return err
}

func setFault(ctl *control, kind testport.FaultKind, name string, on bool) error {
	_, err := ctl.do(controlRequest{Op: "fault", Kind: string(kind), Name: name, On: on})
	return err
}

func sceneCountOf(ctl *control, name string) (uint64, error) {
	resp, err := ctl.do(controlRequest{Op: "scene", Name: name})
	if err != nil {
		return 0, err
	}
	if resp.Count == nil {
		return 0, nil
	}
	return *resp.Count, nil
}

func waitSceneIncrease(ctl *control, name string, before uint64) error {
	for range watchPollTries {
		got, err := sceneCountOf(ctl, name)
		if err != nil {
			return err
		}
		if got > before {
			return nil
		}
		<-clock.NewTimer(clock.Real{}, watchPollInterval).C()
	}
	return fmt.Errorf("scene %q did not advance past %d", name, before)
}

func encodeDerivedWatermark(rawBase string, lsn logentry.LSN) (string, history.DecodedWatermark, error) {
	tok, err := watermark.Decode(rawBase)
	if err != nil {
		return "", history.DecodedWatermark{}, err
	}
	tok.Pos.LSN = lsn
	raw, err := watermark.Encode(tok)
	if err != nil {
		return "", history.DecodedWatermark{}, err
	}
	dec, err := history.DecodeWatchWatermark(raw)
	return raw, dec, err
}

func scrapeOldestSnapshotAge(ctx context.Context, addr string, auth authIdentity) (time.Duration, error) {
	samples, err := readMetrics(ctx, addr, auth)
	if err != nil {
		return 0, err
	}
	for _, s := range samples {
		if s.name == "osmia_snapshot_oldest_age_seconds" {
			return time.Duration(s.value * float64(time.Second)), nil
		}
	}
	return 0, nil
}

func newTestStaticToken() (fencetoken.BearerSecret, string, error) {
	tok, shaHex, err := fencetoken.GenerateStaticToken(rand.Reader)
	if err != nil {
		return fencetoken.BearerSecret{}, "", err
	}
	return fencetoken.NewBearerSecret(tok), shaHex, nil
}

func hasRowID(rows [][]history.Value, want int64) bool {
	for _, r := range rows {
		if len(r) > 0 && r[0].Int64 != nil && *r[0].Int64 == want {
			return true
		}
	}
	return false
}

func mustFenceToken(t string) (string, string, error) {
	tok, err := fencetoken.GenerateFenceToken(rand.Reader)
	if err != nil {
		return "", "", err
	}
	return tok, "fence-ref:" + t, nil
}

func waitWatchInFlightTag(ctx context.Context, e *watchEnv, tag string, done *atomic.Bool) error {
	for range watchPollTries {
		if done != nil && done.Load() {
			return nil
		}
		_, rows, _, err := e.queryWatermarkAndRows(ctx, history.EntryGRPC, "", "SELECT tag FROM system.queries", "", "", opt.None[int]())
		if err != nil {
			return err
		}
		for _, r := range rows {
			if len(r) > 0 && r[0].String != nil && *r[0].String == tag {
				return nil
			}
		}
		<-clock.NewTimer(clock.Real{}, watchPollInterval).C()
	}
	return fmt.Errorf("query tag %q did not appear in system.queries", tag)
}

func openWatchAndAwaitWatching(
	ctx context.Context,
	e *watchEnv,
	cl *serverClient,
	proto history.WatchProtocol,
	worker int,
	tenant, fenceToken, fenceRef, sqlText, tag, afterWM string,
) (watchID int, watching <-chan history.WatchFrameRecord, done <-chan watchCallResult, cancel context.CancelFunc) {
	wCtx, cancelFn := context.WithCancel(ctx)
	wCh := make(chan history.WatchFrameRecord, 1)
	dCh := make(chan watchCallResult, 1)
	id := e.rec.allocID()
	var tnRef opt.Val[history.TenantRef]
	if tenant != "" {
		tnRef = opt.Some(history.TenantRef{Type: "public." + watchTenantType, ID: tenant})
	}
	var afterDec opt.Val[history.DecodedWatermark]
	if afterWM != "" {
		if d, derr := history.DecodeWatchWatermark(afterWM); derr == nil {
			afterDec = opt.Some(d)
		}
	}
	e.rec.append(history.WatchInvokeRecord{
		WatchID:           id,
		Worker:            worker,
		Protocol:          proto,
		Tenant:            tnRef,
		TokenName:         cl.auth.tokenName,
		JWT:               cl.auth.jwt,
		FenceTokenRef:     optString(fenceRef),
		SQL:               sqlText,
		Tag:               optString(tag),
		AfterWatermarkRaw: optString(afterWM),
		AfterWatermark:    afterDec,
		SentAt:            clock.Real{}.Now(),
	})
	_ = testworkers.Start(1, func(int) error {
		stream, err := cl.db.Watch(wCtx, &osmiav1.WatchRequest{
			Tenant:         check.RequestTenant(tenant),
			FenceToken:     fenceToken,
			Sql:            sqlText,
			Tag:            tag,
			AfterWatermark: afterWM,
		})
		if err != nil {
			endRec := watchEndOf(id, worker, err)
			e.rec.append(endRec)
			close(wCh)
			dCh <- watchCallResult{end: endRec, err: err}
			return nil
		}
		defer func() { _ = stream.Close() }()
		var frames []history.WatchFrameRecord
		sentWatching := false
		var streamErr error
		seq := 0
		for {
			msg, rerr := stream.Receive()
			if errors.Is(rerr, io.EOF) {
				break
			}
			if rerr != nil {
				streamErr = rerr
				break
			}
			st := watchFrameStateOf(msg.GetState())
			var wmOpt opt.Val[string]
			var wmDec opt.Val[history.DecodedWatermark]
			if raw := msg.GetWatermark(); raw != "" {
				wmOpt = opt.Some(raw)
				if d, derr := history.DecodeWatchWatermark(raw); derr == nil {
					wmDec = opt.Some(d)
				}
			}
			fr := history.WatchFrameRecord{
				WatchID:      id,
				Worker:       worker,
				FrameSeq:     seq,
				State:        st,
				WatermarkRaw: wmOpt,
				Watermark:    wmDec,
				ObservedAt:   clock.Real{}.Now(),
			}
			seq++
			frames = append(frames, fr)
			e.rec.append(fr)
			if !sentWatching {
				sentWatching = true
				wCh <- fr
			}
			if st == history.WatchFrameChanged {
				break
			}
		}
		if !sentWatching {
			close(wCh)
		}
		endRec := watchEndOf(id, worker, streamErr)
		e.rec.append(endRec)
		dCh <- watchCallResult{frames: frames, end: endRec, err: streamErr}
		return nil
	})
	return id, wCh, dCh, cancelFn
}

type watchCallResult struct {
	frames []history.WatchFrameRecord
	end    history.WatchEndRecord
	err    error
}
