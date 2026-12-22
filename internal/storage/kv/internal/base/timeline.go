package base

import (
	"encoding/hex"
	"time"
)

// TimelineID uniquely identifies one cumulative-uptime timeline on a node.
type TimelineID [16]byte

// IsZero reports whether id is all zero bytes.
func (id TimelineID) IsZero() bool { return id == (TimelineID{}) }

// String returns the lowercase hexadecimal encoding of id.
func (id TimelineID) String() string { return hex.EncodeToString(id[:]) }

// UptimeOrigin returns the non-zero epoch anchor for engine timestamps derived
// from cumulative uptime durations, keeping the zero time reserved for unset
// manifest timestamps.
func UptimeOrigin() time.Time { return time.Unix(1, 0).UTC() }
