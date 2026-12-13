package catalog

import (
	"fmt"
	"strings"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// ObjectID is the ID of a namespace, table, Stream, Consumer, or token. The
// instance gives the IDs from 1 up, and never gives an ID twice, also after
// the object is dropped. 0 is no object.
type ObjectID uint64

// NoNamespace is the namespace ID in the name key of a namespace. A namespace
// is in no namespace, so the part of its key has 0, which is no object ID.
const NoNamespace ObjectID = 0

// The namespace public is the default namespace. Every instance has it, with
// the same ID.
const (
	PublicID   ObjectID = 1
	PublicName          = "public"
)

// ObjectKind is the kind of an object that has a name.
type ObjectKind uint8

// The kinds of objects.
const (
	KindNamespace ObjectKind = iota + 1
	KindTable
	KindStream
	KindConsumer
	KindType
)

// String returns the name of the kind, such as "table".
func (k ObjectKind) String() string {
	switch k {
	case KindNamespace:
		return "namespace"
	case KindTable:
		return "table"
	case KindStream:
		return "stream"
	case KindConsumer:
		return "consumer"
	case KindType:
		return "type"
	}
	return fmt.Sprintf("ObjectKind(%d)", uint8(k))
}

// DescriptorKey returns the descriptor key of the object id.
func DescriptorKey(id ObjectID) []byte { return keyspace.DescriptorKey(uint64(id)) }

// DecodeDescriptorKey returns the object ID of the descriptor key key.
func DecodeDescriptorKey(key []byte) (ObjectID, error) {
	id, err := keyspace.DecodeDescriptorKey(key)
	return ObjectID(id), err
}

// NameKey returns the name key of the object name in the namespace
// namespace. The key of the name of a namespace has NoNamespace.
func NameKey(namespace ObjectID, name string) []byte {
	return keyspace.NameKey(uint64(namespace), name)
}

// NamePrefix returns the bytes at the start of the name keys of the objects
// in namespace.
func NamePrefix(namespace ObjectID) []byte {
	return keyspace.NameGroupSpan(uint64(namespace)).Start
}

// DecodeNameKey returns the namespace ID and the name of the name key key.
func DecodeNameKey(key []byte) (namespace ObjectID, name string, err error) {
	ns, name, err := keyspace.DecodeNameKey(key)
	return ObjectID(ns), name, err
}

// IDCounterKey returns the id_counter key. The instance has one such key.
func IDCounterKey() []byte { return keyspace.IdCounterKey() }

// NameTarget is the value of a name key: the object that has the name.
type NameTarget struct {
	Kind ObjectKind
	ID   ObjectID
}

// EncodeNameTarget returns the value of a name key whose object is t. It
// fails when t has no kind of the list or no object ID.
func EncodeNameTarget(t NameTarget) ([]byte, error) {
	if err := t.validate(); err != nil {
		return nil, fmt.Errorf("encode the value of a name key: %w", err)
	}
	var kind internalv1.ObjectKind
	switch t.Kind {
	case KindNamespace:
		kind = internalv1.ObjectKind_OBJECT_KIND_NAMESPACE
	case KindTable:
		kind = internalv1.ObjectKind_OBJECT_KIND_TABLE
	case KindStream:
		kind = internalv1.ObjectKind_OBJECT_KIND_STREAM
	case KindConsumer:
		kind = internalv1.ObjectKind_OBJECT_KIND_CONSUMER
	case KindType:
		kind = internalv1.ObjectKind_OBJECT_KIND_TYPE
	}
	return marshal(&internalv1.NameTarget{Kind: kind, Id: uint64(t.ID)})
}

// DecodeNameTarget decodes the value of a name key.
func DecodeNameTarget(value []byte) (NameTarget, error) {
	var msg internalv1.NameTarget
	if err := unmarshal(value, &msg); err != nil {
		return NameTarget{}, fmt.Errorf("decode the value of a name key: %w", err)
	}
	t := NameTarget{ID: ObjectID(msg.GetId())}
	switch msg.GetKind() {
	case internalv1.ObjectKind_OBJECT_KIND_NAMESPACE:
		t.Kind = KindNamespace
	case internalv1.ObjectKind_OBJECT_KIND_TABLE:
		t.Kind = KindTable
	case internalv1.ObjectKind_OBJECT_KIND_STREAM:
		t.Kind = KindStream
	case internalv1.ObjectKind_OBJECT_KIND_CONSUMER:
		t.Kind = KindConsumer
	case internalv1.ObjectKind_OBJECT_KIND_TYPE:
		t.Kind = KindType
	case internalv1.ObjectKind_OBJECT_KIND_UNSPECIFIED:
	}
	if err := t.validate(); err != nil {
		return NameTarget{}, fmt.Errorf("decode the value of a name key: %w", err)
	}
	return t, nil
}

func (t NameTarget) validate() error {
	switch {
	case t.Kind < KindNamespace || t.Kind > KindType:
		return fmt.Errorf("the object has a kind that this build does not know")
	case t.ID == 0:
		return fmt.Errorf("the %s has the object ID 0", t.Kind)
	}
	return nil
}

// EncodeIDCounter returns the value of the id_counter key: highest is the
// highest object ID that the instance gave.
func EncodeIDCounter(highest ObjectID) ([]byte, error) {
	value, err := marshal(&internalv1.IdCounter{HighestId: uint64(highest)})
	if err != nil {
		return nil, fmt.Errorf("encode the value of the id_counter key: %w", err)
	}
	return value, nil
}

// IDCounterPrefix returns the bytes of the value of the id_counter key before
// the highest object ID, which follows them as an unsigned varint. So a
// writer that knows the ID only at the commit can write the value without
// this package: the value of the highest ID h of 1 or more is the bytes of
// IDCounterPrefix and then the varint of h.
func IDCounterPrefix() []byte {
	field := (&internalv1.IdCounter{}).ProtoReflect().Descriptor().Fields().ByName("highest_id")
	return protowire.AppendTag(nil, field.Number(), protowire.VarintType)
}

// DecodeIDCounter decodes the value of the id_counter key: the highest object
// ID that the instance gave.
func DecodeIDCounter(value []byte) (ObjectID, error) {
	var msg internalv1.IdCounter
	if err := unmarshal(value, &msg); err != nil {
		return 0, fmt.Errorf("decode the value of the id_counter key: %w", err)
	}
	return ObjectID(msg.GetHighestId()), nil
}

// NotFound returns the OBJECT_NOT_FOUND error of the object of the kind
// objectType, one of the Object constants, with the canonical name name.
func NotFound(objectType, name string) error {
	//msgcheck:allow the message and the metadata hold the kind and the name of an object, which the rule allows
	return dberr.New(reasons.ObjectNotFound, fmt.Sprintf("the %s %s does not exist", KindWords(objectType), name),
		//msgcheck:allow the type of an object is a constant of the callers
		dberr.Field(reasons.MetadataObjectType, objectType),
		//msgcheck:allow the name of an object is allowed in an error
		dberr.Field(reasons.MetadataObjectName, name))
}

// KindWords returns the words of the kind of object objectType, one of the
// Object constants, in a message: "token issuer" for TOKEN_ISSUER.
func KindWords(objectType string) string {
	return strings.ToLower(strings.ReplaceAll(objectType, "_", " "))
}

// Bootstrap returns the mutations of the entry that starts the catalog of a new
// instance: the namespace public at PublicID, its name, and the counter of
// the object IDs at PublicID. A Table / State layer without the id_counter
// key has no catalog, and gets this entry before any transaction reads the
// catalog.
func Bootstrap() ([]logentry.Mutation, error) {
	descriptor, err := EncodeDescriptor(&Namespace{ID: PublicID})
	if err != nil {
		return nil, err
	}
	name, err := EncodeNameTarget(NameTarget{Kind: KindNamespace, ID: PublicID})
	if err != nil {
		return nil, err
	}
	counter, err := EncodeIDCounter(PublicID)
	if err != nil {
		return nil, err
	}
	return []logentry.Mutation{
		logentry.TablePut{Key: DescriptorKey(PublicID), Value: descriptor},
		logentry.TablePut{Key: NameKey(NoNamespace, PublicName), Value: name},
		logentry.TablePut{Key: IDCounterKey(), Value: counter},
	}, nil
}

// marshal encodes msg. The encoding of a message is the same in every run.
func marshal(msg proto.Message) ([]byte, error) {
	return proto.MarshalOptions{Deterministic: true}.Marshal(msg)
}

// unmarshal decodes data into msg. It skips the fields that it does not
// know, because a later build can add fields that only add information.
func unmarshal(data []byte, msg proto.Message) error {
	return proto.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(data, msg)
}
