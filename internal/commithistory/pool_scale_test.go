package commithistory

import (
	"os"
	"testing"
)

func requireScaleRun(t *testing.T) {
	t.Helper()
	if os.Getenv("OSMIA_RUN_HISTORY_SCALE") != "1" {
		t.Skip("set OSMIA_RUN_HISTORY_SCALE=1 to run full-scale commit history pool tests")
	}
}

func TestPool64ShardShortHoldProtectionFullScale(t *testing.T) {
	requireScaleRun(t)
	peak, limit, c1, c5, drops := run64ShardShortHold(t, 1, 12)
	t.Logf("64-shard full scale (12s, 100 tx/s x 3x100B keys): peak=%d cap=%d drops=%d/64 conflicts1s=%d conflicts5s=%d", peak, limit, drops, c1, c5)
	if drops == 0 {
		t.Fatal("expected pool eviction to occur during steady-state writes")
	}
	if peak > limit {
		t.Fatalf("peak pool.Used() = %d > limit %d", peak, limit)
	}
	if c1 != 0 || c5 != 0 {
		t.Fatalf("short-hold HistoryLimit conflicts: 1s=%d 5s=%d, want 0 and 0", c1, c5)
	}
}

func TestPoolSpecLoadWindowFullScale(t *testing.T) {
	requireScaleRun(t)
	for _, shape := range []struct {
		name      string
		keysPerTx int
		keyLen    int
	}{
		{name: "1x300B", keysPerTx: 1, keyLen: 300},
		{name: "3x100B", keysPerTx: 3, keyLen: 100},
	} {
		t.Run(shape.name, func(t *testing.T) {
			maxClean1G, firstLim1G, peak1G, cap1G := runSpecLoadWindow(t, 1<<30, 1, shape.keysPerTx, shape.keyLen, 300)
			t.Logf("%s G=1GiB: maxClean=%ds firstLimit=%ds peak=%d cap=%d", shape.name, maxClean1G, firstLim1G, peak1G, cap1G)
			if peak1G > cap1G {
				t.Fatalf("%s G=1GiB: peak %d > cap %d", shape.name, peak1G, cap1G)
			}
			if firstLim1G != -1 || maxClean1G < 299 {
				t.Fatalf("%s G=1GiB: maxClean=%ds firstLimit=%ds, want no HistoryLimit up to 5 min", shape.name, maxClean1G, firstLim1G)
			}

			maxClean512, firstLim512, peak512, cap512 := runSpecLoadWindow(t, 512<<20, 1, shape.keysPerTx, shape.keyLen, 300)
			t.Logf("%s G=512MiB: maxClean=%ds firstLimit=%ds peak=%d cap=%d", shape.name, maxClean512, firstLim512, peak512, cap512)
			if peak512 > cap512 {
				t.Fatalf("%s G=512MiB: peak %d > cap %d", shape.name, peak512, cap512)
			}
			if firstLim512 < 140 || firstLim512 > 220 {
				t.Fatalf("%s G=512MiB: maxClean=%ds firstLimit=%ds, want shortened window around ~184s", shape.name, maxClean512, firstLim512)
			}
		})
	}
}
