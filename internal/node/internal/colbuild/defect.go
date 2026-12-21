package colbuild

import "github.com/osmiadb/osmia/internal/testkit/testport"

// defectReadSkipsChecksums makes a read of a .cpart file that failed its
// checksum not stop the process, and the State Machine then retires the file
// in a rewrite.
const defectReadSkipsChecksums = "cpart_read_skips_checksums"

func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
