package catsync

import "github.com/osmiadb/osmia/internal/testkit/testport"

// defectSyncFromDiffSkipsDroppedSpans makes a sync of the catalog by the
// difference of two catalogs leave out the range deletions of the dropped and
// changed objects.
const defectSyncFromDiffSkipsDroppedSpans = "sync_from_diff_skips_dropped_spans"

func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
