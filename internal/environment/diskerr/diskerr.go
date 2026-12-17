// Package diskerr marks the errors of the disk after which the process
// stops: a write that could not be made durable, data that could not be read
// correctly, and a defect that a layer that keeps data found in itself. Each
// layer that keeps data on a disk marks its errors with it: the Journal, the
// Table / State layer, and the Stream layer. The stop path tells the cases
// apart by the marks.
//
// A mark keeps the error that it marks. errors.Is reports the mark, and the
// causes of the error.
package diskerr

import "errors"

// ErrWriteFailed marks a write or a sync that failed. The layer cannot tell
// whether the data reached the disk, and a second sync does not make it
// sure, so the layer does not try the write again.
var ErrWriteFailed = errors.New("a write could not be made durable")

// ErrDataCorrupted marks data that the layer could not read correctly: a
// checksum did not match, or a read had an I/O error. The layer does not skip
// or repair the data.
var ErrDataCorrupted = errors.New("committed data could not be read correctly")

// WriteFailed returns err with the mark ErrWriteFailed, or nil when err is
// nil.
func WriteFailed(err error) error { return mark(ErrWriteFailed, err) }

// ErrDefect marks a defect that the layer found in itself, such as a broken
// rule of its files. The layer stops, and the process stops with it.
var ErrDefect = errors.New("the layer that keeps data found a defect")

// Corrupted returns err with the mark ErrDataCorrupted, or nil when err is
// nil.
func Corrupted(err error) error { return mark(ErrDataCorrupted, err) }

// Defect returns err with the mark ErrDefect, or nil when err is nil.
func Defect(err error) error { return mark(ErrDefect, err) }

// Outside returns err with the mark of its chain outside: ErrDataCorrupted,
// ErrWriteFailed, or ErrDefect, the first of them, in this order, that is in
// the chain. The message of that mark is then the whole message of err, with
// the text that a layer put around an inner mark, such as the name of a
// file. Outside returns err when no mark is in its chain.
func Outside(err error) error {
	switch {
	case errors.Is(err, ErrDataCorrupted):
		return Corrupted(err)
	case errors.Is(err, ErrWriteFailed):
		return WriteFailed(err)
	case errors.Is(err, ErrDefect):
		return Defect(err)
	}
	return err
}

func mark(kind, err error) error {
	if err == nil {
		return nil
	}
	return &Error{kind: kind, err: err}
}

// Error is an error with a mark. Its message is the message of the error
// that it marks.
type Error struct {
	kind error
	err  error
}

func (e *Error) Error() string { return e.err.Error() }

func (e *Error) Unwrap() error { return e.err }

func (e *Error) Is(target error) bool { return target == e.kind }
