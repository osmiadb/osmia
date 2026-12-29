package uptime

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
)

func TestFrozenVirtualDoesNotSpinNearSaveDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		if err := fsys.Mkdir("data"); err != nil {
			t.Fatal(err)
		}
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		tr, err := Open(fsys, "data", v, false)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := v.Advance(SaveInterval - time.Microsecond); err != nil {
			t.Fatal(err)
		}
		ex := background.New(background.Options{Clock: v})
		t.Cleanup(func() {
			if cerr := tr.Close(); cerr != nil {
				t.Errorf("tr.Close: %v", cerr)
			}
			if cerr := ex.Close(); cerr != nil {
				t.Errorf("ex.Close: %v", cerr)
			}
		})
		var steps atomic.Int64
		task := ex.Register("probe save", background.Maintenance, func(ctx context.Context) (background.Next, error) {
			steps.Add(1)
			return tr.saveStep(ctx)
		}, func(err error) { t.Error(err) })
		t.Cleanup(func() { _ = task.Close() })
		task.Wake()
		synctest.Wait()
		<-clock.NewElapsedTimer(100 * time.Millisecond).C()
		synctest.Wait()
		if got := steps.Load(); got != 1 {
			t.Fatalf("frozen 1us before SaveInterval ran %d steps in 100ms, want 1", got)
		}
		if _, err := v.Advance(time.Microsecond); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := steps.Load(); got != 2 {
			t.Fatalf("after Advance(1us), steps = %d, want 2", got)
		}
	})
}
