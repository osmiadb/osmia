package codec

import "github.com/osmiadb/osmia/internal/testkit/testport"

// defectNullInNotNull makes a statement write a row with NULL in a column that
// does not allow NULL, instead of failing with NOT_NULL_VIOLATION.
const defectNullInNotNull = "null_in_not_null_column"

// defectOn reports whether the defect switch name is on. It is false in the
// release build.
func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
