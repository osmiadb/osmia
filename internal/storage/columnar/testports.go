package columnar

import (
	"encoding/binary"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The defect switches of the test-only build that a test turns on through
// the port of the defects, also in a server process. Each one breaks one
// invariant of the Columnar Store, so that a test shows that the check of
// that invariant reports the break. The release build has none of them.
const (
	// defectFlushDropsARow makes a flush of the MemParts write each part
	// without the last row of its MemPart, and still empty the MemPart
	// (CL-1).
	defectFlushDropsARow = "columnar_flush_drops_a_row"
	// defectPartNameVaries makes the name of each part also hash the number
	// of the parts that the process wrote before it (CL-3).
	defectPartNameVaries = "columnar_part_name_varies"
	// defectPartsStayOnDisk makes the Store keep each part on the disk when
	// no state names it and no snapshot reads it (CL-4).
	defectPartsStayOnDisk = "columnar_parts_stay_on_disk"
)

// The scenes of the Columnar Store that the test-only build counts.
const (
	// sceneMemPartFlushed is a flush of the MemParts into parts after an
	// entry whose rows reach the bytes of a flush. A flush with force, at a
	// checkpoint or at Close, does not count.
	sceneMemPartFlushed = "columnar_mempart_flushed"
	// sceneStepWithOlderSnapshot is a commit of a merge or a rewrite while a
	// snapshot of a state before the step is open.
	sceneStepWithOlderSnapshot = "columnar_step_with_older_snapshot"
	// scenePurgeSingleTenantPart is a deletion of a tenant that removes a
	// part that holds only rows of that tenant.
	scenePurgeSingleTenantPart = "columnar_purge_single_tenant_part"
	// scenePurgeRewriteMixedPart is a plan of a rewrite of a part that holds
	// rows of a tenant whose rows a deletion removed, and rows of other
	// tenants.
	scenePurgeRewriteMixedPart = "columnar_purge_rewrite_mixed_part"
	// sceneReverseStopped is a scan in the reverse order of the time that
	// its reader stops before its end.
	sceneReverseStopped = "columnar_reverse_limit_stopped"
)

// defectOn reports whether the defect switch name is on. It is false in the
// release build.
func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }

// partsWritten counts the parts that the process wrote, for
// defectPartNameVaries.
var partsWritten atomic.Uint64

// nameNonce returns the bytes that defectPartNameVaries adds to the hash of
// the name of a part, or nil when the defect is off.
func nameNonce() []byte {
	if !defectOn(defectPartNameVaries) {
		return nil
	}
	return binary.AppendUvarint(nil, partsWritten.Add(1))
}
