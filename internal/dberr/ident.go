package dberr

import (
	"log/slog"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// Ident is the name or the ID of an object, which an error or a log line may
// hold. The zero value is the empty name.
type Ident struct {
	s string
}

// String returns the text of the identifier.
func (i Ident) String() string { return i.s }

// LogValue returns the text of the identifier as a string value.
func (i Ident) LogValue() slog.Value { return slog.StringValue(i.s) }

// Named is a type whose value has a name that an error or a log line may
// hold. IdentName returns that name.
type Named interface {
	IdentName() string
}

// IdentOf returns the name of n as an identifier.
func IdentOf(n Named) Ident { return Ident{s: n.IdentName()} }

// Qualified returns the name of the object name in the namespace ns: ns, a
// period, and name.
func Qualified(ns, name Ident) Ident { return Ident{s: ns.s + "." + name.s} }

// apiFiles holds only the files of the schema of the API, so that no other
// file that the process registers can give a name.
var apiFiles = func() *protoregistry.Files {
	files := new(protoregistry.Files)
	for _, f := range []protoreflect.FileDescriptor{
		osmiav1.File_osmia_v1_database_service_proto,
		osmiav1.File_osmia_v1_test_service_proto,
	} {
		if err := files.RegisterFile(f); err != nil {
			// Invariant: generated API file descriptors are fixed at build time.
			panic(err)
		}
	}
	return files
}()

// ProtoIdent returns the full name of a descriptor of the schema of the API,
// such as a method or a message, as an identifier. ok is false when no
// descriptor of the schema of the API has the name.
func ProtoIdent(fullName protoreflect.FullName) (_ Ident, ok bool) {
	d, err := apiFiles.FindDescriptorByName(fullName)
	if err != nil {
		return Ident{}, false
	}
	return Ident{s: string(d.FullName())}, true
}
