//go:build osmiatest

package harness

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/watermark"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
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

func waitSceneAtLeast(ctl *control, name string, target uint64) error {
	for range watchPollTries {
		got, err := sceneCountOf(ctl, name)
		if err != nil {
			return err
		}
		if got >= target {
			return nil
		}
		<-clock.NewTimer(clock.Real{}, watchPollInterval).C()
	}
	return fmt.Errorf("scene %q did not reach %d", name, target)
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
	return 0, errors.New("metric osmia_snapshot_oldest_age_seconds not found in /metrics")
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
