package harness

import (
	"reflect"
	"testing"
)

func TestTheSeedDecidesTheLoad(t *testing.T) {
	a, b := newLoad(20261130), newLoad(20261130)
	if !reflect.DeepEqual(a, b) {
		t.Error("two loads of the same seed differ")
	}
	if reflect.DeepEqual(a, newLoad(20261131)) {
		t.Error("the loads of two seeds are the same")
	}
	c1, c2 := newSeedClock(5), newSeedClock(5)
	for i := range 100 {
		if t1, t2 := c1.WallNow().Time(), c2.WallNow().Time(); !t1.Equal(t2) {
			t.Fatalf("reading %d of two clocks of the same seed is %s and %s", i, t1, t2)
		}
	}
}

func TestStepTouchesStreamRecognizesTruncateEvent(t *testing.T) {
	if !stepTouchesStream("TRUNCATE EVENT el_test", "el_test") {
		t.Fatal("stepTouchesStream returned false for matching TRUNCATE EVENT")
	}
	if stepTouchesStream("TRUNCATE EVENT el_other", "el_test") {
		t.Fatal("stepTouchesStream returned true for non-matching TRUNCATE EVENT")
	}
}
