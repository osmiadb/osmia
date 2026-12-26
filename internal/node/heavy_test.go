package node

import (
	"context"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type discardRows struct{ count int64 }

func (d *discardRows) Columns([]exec.Column) error { return nil }
func (d *discardRows) Row(vals []types.Value) error {
	if len(vals) == 1 {
		d.count = vals[0].AsInt64()
	}
	return nil
}

func TestHeavyStatementMetricsOnNode(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	h, _, codes := testHalter()
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("new metrics registry: %v", err)
	}
	n, err := Open(withExecutor(t, Options{InMemory: true, Clock: clk, Metrics: reg, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open node: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("close node: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("lead: %v", err)
	}
	wantSeats := max(1, runtime.GOMAXPROCS(0)/2)

	if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "CREATE TABLE big (id INT64, payload STRING, PRIMARY KEY (id))"},
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	for off := 0; off < 5000; off += 500 {
		var b strings.Builder
		b.WriteString("INSERT INTO big (id, payload) VALUES ")
		for i := range 500 {
			if i > 0 {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "(%d, '%s')", off+i+1, strings.Repeat("x", 128))
		}
		if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: b.String()}}, nil, nil); err != nil {
			t.Fatalf("insert at %d: %v", off, err)
		}
	}

	holders := make([]seats.Turn, wantSeats)
	for i := range holders {
		holders[i].Enable(n.seats, seats.NewStatement())
		if err := holders[i].Step(t.Context(), seats.HeavyAfter, nil); err != nil {
			t.Fatalf("holder %d acquire: %v", i, err)
		}
	}

	var qErr error
	var rows discardRows
	if err := testworkers.EachOn(2, 2, func(i int) error {
		if i == 0 {
			qErr = lead.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM big", nil, &rows)
			return nil
		}
		for n.seats.Snapshot().Waiting < 1 {
			runtime.Gosched()
		}
		mid := scrapeMetricLines(t, reg)
		if got, want := mid["osmia_heavy_statement_seats"], fmt.Sprintf("osmia_heavy_statement_seats %d", wantSeats); got != want {
			return fmt.Errorf("mid seats = %q, want %q", got, want)
		}
		if got, want := mid["osmia_heavy_statements_running"], fmt.Sprintf("osmia_heavy_statements_running %d", wantSeats); got != want {
			return fmt.Errorf("mid running = %q, want %q", got, want)
		}
		if got := mid["osmia_heavy_statements_waiting"]; got != "osmia_heavy_statements_waiting 1" {
			return fmt.Errorf("mid waiting = %q, want 1", got)
		}
		if _, err := clk.Advance(42 * time.Millisecond); err != nil {
			for j := range holders {
				holders[j].Release()
			}
			return err
		}
		for j := range holders {
			holders[j].Release()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if qErr != nil {
		t.Fatalf("heavy query err: %v", qErr)
	}
	if rows.count != 5000 {
		t.Fatalf("heavy query count = %d, want 5000", rows.count)
	}

	after := scrapeMetricLines(t, reg)
	if got := after["osmia_heavy_statements_running"]; got != "osmia_heavy_statements_running 0" {
		t.Errorf("after running = %q, want 0", got)
	}
	if got := after["osmia_heavy_statements_waiting"]; got != "osmia_heavy_statements_waiting 0" {
		t.Errorf("after waiting = %q, want 0", got)
	}
	if got := after["osmia_heavy_statement_wait_seconds_count"]; got != "osmia_heavy_statement_wait_seconds_count 1" {
		t.Errorf("wait count = %q, want 1", got)
	}
	sumLine := after["osmia_heavy_statement_wait_seconds_sum"]
	fields := strings.Fields(sumLine)
	if len(fields) != 2 {
		t.Fatalf("unexpected wait sum line: %q", sumLine)
	}
	gotSum, err := strconv.ParseFloat(fields[1], 64)
	if err != nil || gotSum < 0.042 {
		t.Errorf("wait sum = %q (%v), want >= 0.042", sumLine, err)
	}
}
