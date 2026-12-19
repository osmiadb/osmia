// Package outboxkey is a stub of internal/format/keyspace/outboxkey.
package outboxkey

type TargetIdent struct{ s string }

func ParseTargetIdent(name string) (TargetIdent, bool) { return TargetIdent{s: name}, true }

func (t TargetIdent) IdentName() string { return t.s }
