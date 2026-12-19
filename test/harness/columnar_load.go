package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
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
	var got float64
	for range awaitPartsReads {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/metrics", nil)
		if err != nil {
			return err
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return fmt.Errorf("read the metrics of the server: %w", err)
		}
		body, err := io.ReadAll(res.Body)
		err = errors.Join(err, res.Body.Close())
		if err != nil {
			return fmt.Errorf("read the metrics of the server: %w", err)
		}
		for line := range strings.Lines(string(body)) {
			if rest, ok := strings.CutPrefix(line, "osmia_columnar_parts "); ok {
				if got, err = strconv.ParseFloat(strings.TrimSpace(rest), 64); err != nil {
					return fmt.Errorf("read the metric osmia_columnar_parts: %w", err)
				}
			}
		}
		if got >= float64(n) {
			return nil
		}
		<-clock.NewTimer(clock.Real{}, awaitPartsEvery).C()
	}
	return fmt.Errorf("the server holds %v .cpart files after %s, want %d", got, awaitPartsEvery*awaitPartsReads, n)
}
