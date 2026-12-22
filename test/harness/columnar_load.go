package harness

import (
	"context"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// The polls of awaitColumnarParts: the time between two reads of the
// metrics, and the most reads.
const (
	awaitPartsEvery = 50 * time.Millisecond
	awaitPartsReads = 600
)

// awaitColumnarParts waits until the metric osmia_columnar_parts of the
// server at the address addr is n or more: until the steps of the
// projection installed the files that a request after it needs. It fails
// when the server does not reach n files in awaitPartsReads reads.
func awaitColumnarParts(ctx context.Context, addr string, n int) error {
	return awaitColumnarPartsWithAuth(ctx, addr, authIdentity{}, n)
}

func awaitColumnarPartsWithAuth(ctx context.Context, addr string, auth authIdentity, n int) error {
	var got float64
	for range awaitPartsReads {
		samples, err := readMetricsWithAuth(ctx, addr, auth)
		if err != nil {
			return fmt.Errorf("read the metrics of the server: %w", err)
		}
		for _, s := range samples {
			if s.name == "osmia_columnar_parts" {
				got = s.value
			}
		}
		if got >= float64(n) {
			return nil
		}
		<-clock.NewTimer(clock.Real{}, awaitPartsEvery).C()
	}
	return fmt.Errorf("the server holds %v .cpart files after %s, want %d", got, awaitPartsEvery*awaitPartsReads, n)
}
