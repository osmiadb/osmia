package check

import (
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// keyGroup is the sends of one idempotency key of one tenant belonging to one
// logical request.
type keyGroup = checkcore.KeyGroup

// Replayed reports whether op got the first response of its key replayed.
func Replayed(op history.Op) bool { return checkcore.Replayed(op) }
