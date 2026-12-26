package account

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func waitPool(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	for range 10000 {
		synctest.Wait()
		if cond() {
			return
		}
	}
	t.Fatal(msg)
}

func TestImmediatePostYieldReseatThroughAccount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		pool := seats.NewPool(clk, 1)

		txA := NewRequest(t.Context(), tenant.Key{}, User).Transaction(func() error { return nil })
		stmtA := seats.NewStatement()
		txA.EnableSeats(pool, stmtA)
		if err := txA.PassRows(int(seats.HeavyAfter), 0); err != nil {
			t.Fatalf("A initial heavy pass: %v", err)
		}
		txA.Yield()

		txB := NewRequest(t.Context(), tenant.Key{}, User).Transaction(func() error { return nil })
		txB.EnableSeats(pool, seats.NewStatement())
		if err := txB.PassRows(int(seats.HeavyAfter), 0); err != nil {
			t.Fatalf("B acquire: %v", err)
		}

		rowsRead := 1
		done := make(chan error, 1)
		go func() {
			// Single 1-unit Pass(0) immediately after Yield must block before row 2.
			if err := txA.Pass(0); err != nil {
				done <- err
				return
			}
			rowsRead++
			txA.ReleaseTurn()
			done <- nil
		}()

		waitPool(t, func() bool { return pool.Snapshot().Waiting == 1 && stmtA.IsWaiting() }, "A did not re-seat on first Pass after Yield")
		if rowsRead != 1 {
			t.Fatalf("A read row %d before re-acquiring seat", rowsRead)
		}
		txB.ReleaseTurn()
		if err := <-done; err != nil {
			t.Fatalf("A after release: %v", err)
		}
		if rowsRead != 2 {
			t.Fatalf("rowsRead = %d, want 2", rowsRead)
		}
	})
}

func TestPassRowsCountsFullUnits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		pool := seats.NewPool(clk, 1)

		holder := NewRequest(t.Context(), tenant.Key{}, User).Transaction(func() error { return nil })
		holder.EnableSeats(pool, seats.NewStatement())
		if err := holder.PassRows(int(seats.HeavyAfter), 0); err != nil {
			t.Fatal(err)
		}

		tx := NewRequest(t.Context(), tenant.Key{}, User).Transaction(func() error { return nil })
		tx.EnableSeats(pool, seats.NewStatement())
		done := make(chan error, 1)
		go func() {
			done <- tx.PassRows(2048, 32<<20)
		}()
		waitPool(t, func() bool { return pool.Snapshot().Waiting == 1 }, "single large PassRows did not become heavy")
		if got := tx.WorkUnits(); got != 2048+(32<<20)/passUnitBytes {
			t.Fatalf("WorkUnits = %d, want %d", got, 2048+(32<<20)/passUnitBytes)
		}
		holder.ReleaseTurn()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		tx.ReleaseTurn()
	})
}

func TestForkJoinTurnInheritanceAggregationAndReset(t *testing.T) {
	t.Run("heavy caller child takes seat on first check after Statement", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			pool := seats.NewPool(clk, 1)

			parent := NewRequest(t.Context(), tenant.Key{}, User).Transaction(func() error { return nil })
			parent.EnableSeats(pool, seats.NewStatement())
			if err := parent.PassRows(int(seats.HeavyAfter), 0); err != nil {
				t.Fatal(err)
			}
			parent.Yield()

			child := parent.Part(func() error { return nil })
			childStmt := child.Statement()

			holder := NewRequest(t.Context(), tenant.Key{}, User).Transaction(func() error { return nil })
			holder.EnableSeats(pool, seats.NewStatement())
			if err := holder.PassRows(int(seats.HeavyAfter), 0); err != nil {
				t.Fatal(err)
			}

			done := make(chan error, 1)
			go func() {
				done <- childStmt.Pass(0)
			}()
			waitPool(t, func() bool { return pool.Snapshot().Waiting == 1 }, "heavy parent child did not queue on first Pass after Statement()")
			if _, err := clk.Advance(12 * time.Millisecond); err != nil {
				t.Fatal(err)
			}
			holder.ReleaseTurn()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			child.ReleaseTurn()
			if child.WaitDuration() != 12*time.Millisecond {
				t.Fatalf("child WaitDuration = %v, want 12ms", child.WaitDuration())
			}
		})
	})

	t.Run("light caller sums 4x2000 child units and runs heavy after MergeShard", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			pool := seats.NewPool(clk, 1)

			parent := NewRequest(t.Context(), tenant.Key{}, User).Transaction(func() error { return nil })
			parent.EnableSeats(pool, seats.NewStatement())
			parentStmt := parent.Statement()

			for range 4 {
				child := parent.Part(func() error { return nil })
				childStmt := child.Statement()
				if err := childStmt.PassRows(2000, 0); err != nil {
					t.Fatal(err)
				}
				child.ReleaseTurn()
				parentStmt.MergeShard(childStmt)
			}
			if got := parent.WorkUnits(); got != 8000 {
				t.Fatalf("merged WorkUnits = %d, want 8000", got)
			}

			holder := NewRequest(t.Context(), tenant.Key{}, User).Transaction(func() error { return nil })
			holder.EnableSeats(pool, seats.NewStatement())
			if err := holder.PassRows(int(seats.HeavyAfter), 0); err != nil {
				t.Fatal(err)
			}

			done := make(chan error, 1)
			go func() {
				done <- parentStmt.Pass(0)
			}()
			waitPool(t, func() bool { return pool.Snapshot().Waiting == 1 }, "post-ForkJoin parent did not run heavy on first Pass")
			if _, err := clk.Advance(20 * time.Millisecond); err != nil {
				t.Fatal(err)
			}
			holder.ReleaseTurn()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			parent.FinishStatement()

			// Starting a second statement resets work units and heavy state but keeps WaitDuration.
			parent.ResetTurn()
			parent.EnableSeats(pool, seats.NewStatement())
			if got := parent.WorkUnits(); got != 0 {
				t.Fatalf("WorkUnits after ResetTurn = %d, want 0", got)
			}
			if got := parent.WaitDuration(); got != 20*time.Millisecond {
				t.Fatalf("WaitDuration after ResetTurn = %v, want 20ms", got)
			}
			// Must stay light below HeavyAfter while holder holds the seat.
			if err := holder.PassRows(int(seats.HeavyAfter), 0); err != nil {
				t.Fatal(err)
			}
			if err := parent.PassRows(int(seats.HeavyAfter-1), 0); err != nil {
				t.Fatal(err)
			}
			if sn := pool.Snapshot(); sn.Waiting != 0 || sn.Running != 1 {
				t.Fatalf("second statement took seat below HeavyAfter: %+v", sn)
			}
			holder.ReleaseTurn()
		})
	})
}

// A loop checks its context even when each turn also yields or forks: only a
// check starts the count of the work since the last check again.
func TestCheckNotPutOffByYieldOrForkJoin(t *testing.T) {
	for _, tc := range []struct {
		name string
		turn func(tx *Transaction)
	}{
		{name: "yield", turn: func(tx *Transaction) { tx.Yield() }},
		{name: "part", turn: func(tx *Transaction) { tx.Part(func() error { return nil }) }},
		{name: "inherit turn", turn: func(tx *Transaction) {
			new(Transaction).InheritTurn(tx)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			tx := NewRequest(ctx, tenant.Key{}, User).Transaction(func() error { return nil })
			cancel()
			var err error
			for i := 0; i < passWork && err == nil; i++ {
				tc.turn(tx)
				err = tx.Pass(0)
			}
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Pass within %d turns = %v, want context.Canceled", passWork, err)
			}
		})
	}
}
