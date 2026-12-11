package background

import (
	"fmt"
	"testing"
)

// TestClassesHaveNames checks the list of the classes: each class below
// classCount has a name of its own, and the value after the last is no
// class.
func TestClassesHaveNames(t *testing.T) {
	want := map[Class]string{Autonomous: "autonomous", Maintenance: "maintenance"}
	if classCount != len(want) {
		t.Fatalf("classCount = %d, want %d", classCount, len(want))
	}
	for c := range Class(classCount) {
		if got := c.String(); got != want[c] {
			t.Errorf("Class(%d).String() = %q, want %q", c, got, want[c])
		}
	}
	if got, want := Class(classCount).String(), fmt.Sprintf("class %d", classCount); got != want {
		t.Errorf("Class(%d).String() = %q, want %q", classCount, got, want)
	}
}
