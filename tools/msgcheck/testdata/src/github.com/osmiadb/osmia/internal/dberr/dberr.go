// Package dberr is a stub of the package of the errors of the server.
package dberr

type Error struct{}

type FieldValue struct{}

func New(e int, message string, fields ...FieldValue) *Error { return nil }

func NewMsg(e int, message Msg, fields ...FieldValue) *Error { return nil }

func Internal(cause error) *Error { return nil }

func Field(f int, v ConstMsg) FieldValue { return FieldValue{} }

func (e *Error) Error() string { return "" }

func (e *Error) Within(what string) *Error { return e }

func (e *Error) Reason() int { return 0 }

type Ident struct{ s string }

type Msg struct{ s string }

type ConstMsg string

type Named interface{ IdentName() string }

func IdentOf(n Named) Ident { return Ident{s: n.IdentName()} }

func Const(text ConstMsg) Msg { return Msg{s: string(text)} }

func Sprintf(format ConstMsg, args ...any) Msg { return Msg{} }

func FieldIdent(f int, v Ident) FieldValue { return FieldValue{} }

func FieldInt(f int, v int64) FieldValue { return FieldValue{} }

func FieldUint(f int, v uint64) FieldValue { return FieldValue{} }

func FieldMsg(f int, v Msg) FieldValue { return FieldValue{} }
