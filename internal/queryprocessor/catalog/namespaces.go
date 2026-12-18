package catalog

import "github.com/osmiadb/osmia/internal/format/keyspace"

// SystemName is the name of the namespace system, which holds the system
// views. The catalog has no namespace of this name: the views are the
// objects of the namespace. The DB reserves it: no statement creates,
// changes, or drops an object in it, and no statement creates or drops it.
const SystemName = "system"

// BuiltIn reports whether name is the name of a namespace that every
// instance has, and that no statement drops: public or system.
func BuiltIn(name string) bool { return name == PublicName || name == SystemName }

// NameSpan returns the span of the name keys of the objects in the
// namespace ns.
func NameSpan(ns ObjectID) keyspace.Span { return keyspace.NameGroupSpan(ns) }
