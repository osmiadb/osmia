// Package types is a stub of the package of the values of rows.
package types

type Kind int

type Value struct{}

func (v Value) IsNull() bool       { return false }
func (v Value) Kind() Kind         { return 0 }
func (v Value) Len() int           { return 0 }
func (v Value) Entries() int       { return 0 }
func (v Value) AsInt64() int64     { return 0 }
func (v Value) AsFloat64() float64 { return 0 }
func (v Value) AsString() string   { return "" }
func (v Value) AsBool() bool       { return false }
func (v Value) Elems() []Value     { return nil }

type ValidName struct{ s string }

func (n ValidName) IdentName() string { return n.s }

func ParseName(objectType, name string) (ValidName, error) { return ValidName{s: name}, nil }

func ParseOutputName(name string, quoted bool) (ValidName, error) { return ValidName{s: name}, nil }
