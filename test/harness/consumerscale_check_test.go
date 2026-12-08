package harness_test

import (
	"testing"

	"github.com/osmiadb/osmia/test/harness"
)

// scaleHeapError is the error of the difference of two measures of the live
// heap, each the median of its rounds: two medians of the same work differ
// by up to about 52 KiB in 200 runs.
const scaleHeapError = 128 << 10

// TestConsumerMemoryCheck checks the bounds of a measure of the memory of
// the Consumers on live heaps of runs that keep the bounds, of runs in which
// one node holds more or less than its round, and of runs whose memory grows
// with idle tenants or faster than the active tenants.
func TestConsumerMemoryCheck(t *testing.T) {
	for _, tc := range []struct {
		name  string
		heaps [4][]int64
		ok    bool
	}{
		{"a run that keeps the bounds", [4][]int64{
			{1615752, 1587056, 1596600}, {1609888, 1622728, 1616592},
			{1696056, 1714888, 1706552}, {1906024, 1893520, 1914576},
		}, true},
		// The live heaps of a run in the CI, in which the node of fewer
		// active tenants held little and the node of more held much: 88016
		// and 1191008 bytes of growth.
		{"one round of a node with fewer active tenants that holds little and of one with more that holds much", [4][]int64{
			{2356000}, {2376752}, {2444016}, {3547008},
		}, true},
		{"one node that holds hundreds of KiB more than the others", [4][]int64{
			{1591024, 1612000, 1605000}, {2040000, 1600000, 1608000},
			{1716824, 1700000, 1705000}, {2320904, 1905000, 1898000},
		}, true},
		{"the first node of a process that finds less memory allocated before it", [4][]int64{
			{1548896, 1617200, 1620424}, {1606136, 1612000, 1615000},
			{1697264, 1699096, 1704616}, {1897600, 1902392, 1917256},
		}, true},
		{"memory that grows with idle tenants", [4][]int64{
			{1600000, 1600000, 1600000}, {1800000, 1790000, 1810000},
			{1700000, 1700000, 1700000}, {1900000, 1900000, 1900000},
		}, false},
		{"memory of each active tenant that grows with the active tenants", [4][]int64{
			{1600000, 1600000, 1600000}, {1600000, 1600000, 1600000},
			{1700000, 1700000, 1700000}, {4300000, 4310000, 4290000},
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := harness.ConsumerMemory{Heaps: tc.heaps}
			if err := m.Check(scaleHeapError); (err == nil) != tc.ok {
				t.Errorf("%s: the check returned %v", m, err)
			}
		})
	}
}
