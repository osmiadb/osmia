// Package dberr is a stub of the package of the errors of the server.
package dberr

type Error struct{}

type FieldValue struct{}

func New(e int, message string, fields ...FieldValue) *Error { return nil }

func Internal(cause error) *Error { return nil }

func Field(f int, v string) FieldValue { return FieldValue{} }

func (e *Error) Error() string { return "" }

func (e *Error) Within(what string) *Error { return e }

func (e *Error) Reason() int { return 0 }
