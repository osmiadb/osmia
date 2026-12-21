package base

import "errors"

// JoinErr combines first and next with errors.Join, preserving the identity of
// first when next is nil or errors.Is(first, next) holds. This avoids wrapping
// a sticky disk failure into a new joined error when both operations observe
// the same failure, while joining distinct or newly wrapped secondary errors.
func JoinErr(first, next error) error {
	switch {
	case first == nil:
		return next
	case next == nil || errors.Is(first, next):
		return first
	default:
		return errors.Join(first, next)
	}
}
