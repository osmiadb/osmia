package catalog

import (
	"errors"
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// ObjectID is the ID of a catalog object, as ids defines it.
type ObjectID = ids.ObjectID

// NoNamespace is the namespace ID in the name key of a namespace. A namespace
// is in no namespace, so the part of its key has 0, which is no object ID.
const NoNamespace ObjectID = 0

// The namespace public is the default namespace. Every instance has it, with
// the same ID.
const (
	PublicID   ObjectID = 1
	PublicName          = "public"
)

// PublicNameIdent returns the validated identifier for the public namespace.
func PublicNameIdent() dberr.Ident {
	vn, err := types.ParseName("schema", PublicName)
	if err != nil {
		panic("catalog: invalid public namespace name: " + err.Error()) // unreachable: PublicName is a valid constant name
	}
	return dberr.IdentOf(vn)
}

// ObjectKind is the kind of an object that has a name.
type ObjectKind uint8

// The kinds of objects.
const (
	KindNamespace ObjectKind = iota + 1
	KindTable
	KindStream
	KindConsumer
	KindType
	KindQueue
	KindSchedule
	KindEvent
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
	case KindQueue:
		return "queue"
	case KindSchedule:
		return "schedule"
	case KindEvent:
		return "event"
	}
	return fmt.Sprintf("ObjectKind(%d)", uint8(k))
}

// IdentName returns the name of the kind for errors and logs.
func (k ObjectKind) IdentName() string {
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
	case KindQueue:
		return "queue"
	case KindSchedule:
		return "schedule"
	case KindEvent:
		return "event"
	}
	return "object"
}

// ObjectType returns the type of an object of the kind k, as an error and
// EXPLAIN name it, one of the Object constants, such as ObjectTable.
func (k ObjectKind) ObjectType() string {
	switch k {
	case KindNamespace:
		return ObjectSchema
	case KindTable:
		return ObjectTable
	case KindStream:
		return ObjectStream
	case KindConsumer:
		return ObjectConsumer
	case KindType:
		return ObjectNominalType
	case KindQueue:
		return ObjectQueue
	case KindSchedule:
		return ObjectSchedule
	case KindEvent:
		return ObjectEvent
	}
	return k.String()
}

// ReceiptKind maps a catalog object kind that owns receipts to its
// commitrequest.ReceiptObjectKind.
func (k ObjectKind) ReceiptKind() (commitrequest.ReceiptObjectKind, bool) {
	switch k {
	case KindStream:
		return commitrequest.ReceiptObjectStream, true
	case KindQueue:
		return commitrequest.ReceiptObjectQueue, true
	case KindConsumer:
		return commitrequest.ReceiptObjectConsumer, true
	case KindSchedule:
		return commitrequest.ReceiptObjectSchedule, true
	case KindNamespace, KindTable, KindType, KindEvent:
		return 0, false
	}
	return 0, false
}

// DescriptorKey returns the descriptor key of the object id.
func DescriptorKey(id ObjectID) []byte { return keyspace.DescriptorKey(id) }

// DecodeDescriptorKey returns the object ID of the descriptor key key.
func DecodeDescriptorKey(key []byte) (ObjectID, error) {
	id, err := keyspace.DecodeDescriptorKey(key)
	return ObjectID(id), err
}

// NameKey returns the name key of the object name in the namespace
// namespace. The key of the name of a namespace has NoNamespace.
func NameKey(namespace ObjectID, name string) []byte {
	return keyspace.NameKey(namespace, name)
}

// NamePrefix returns the bytes at the start of the name keys of the objects
// in namespace.
func NamePrefix(namespace ObjectID) []byte {
	return keyspace.NameGroupSpan(namespace).Start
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
	return marshal(&internalv1.NameTarget{Kind: objectKindMessage(t.Kind), Id: uint64(t.ID)})
}

// objectKindMessage returns the kind k in a message, or
// OBJECT_KIND_UNSPECIFIED for a kind that is not on the list.
func objectKindMessage(k ObjectKind) internalv1.ObjectKind {
	switch k {
	case KindNamespace:
		return internalv1.ObjectKind_OBJECT_KIND_NAMESPACE
	case KindTable:
		return internalv1.ObjectKind_OBJECT_KIND_TABLE
	case KindStream:
		return internalv1.ObjectKind_OBJECT_KIND_STREAM
	case KindConsumer:
		return internalv1.ObjectKind_OBJECT_KIND_CONSUMER
	case KindType:
		return internalv1.ObjectKind_OBJECT_KIND_TYPE
	case KindQueue:
		return internalv1.ObjectKind_OBJECT_KIND_QUEUE
	case KindSchedule:
		return internalv1.ObjectKind_OBJECT_KIND_SCHEDULE
	case KindEvent:
		return internalv1.ObjectKind_OBJECT_KIND_EVENT
	}
	return internalv1.ObjectKind_OBJECT_KIND_UNSPECIFIED
}

// objectKind returns the kind of the message msg, or 0 for a kind that this
// build does not know.
func objectKind(msg internalv1.ObjectKind) ObjectKind {
	switch msg {
	case internalv1.ObjectKind_OBJECT_KIND_NAMESPACE:
		return KindNamespace
	case internalv1.ObjectKind_OBJECT_KIND_TABLE:
		return KindTable
	case internalv1.ObjectKind_OBJECT_KIND_STREAM:
		return KindStream
	case internalv1.ObjectKind_OBJECT_KIND_CONSUMER:
		return KindConsumer
	case internalv1.ObjectKind_OBJECT_KIND_TYPE:
		return KindType
	case internalv1.ObjectKind_OBJECT_KIND_QUEUE:
		return KindQueue
	case internalv1.ObjectKind_OBJECT_KIND_SCHEDULE:
		return KindSchedule
	case internalv1.ObjectKind_OBJECT_KIND_EVENT:
		return KindEvent
	case internalv1.ObjectKind_OBJECT_KIND_UNSPECIFIED:
	}
	return 0
}

// childKind returns the kind of the object of a TypeUser or of an
// IncomingTableLink in the message msg. OBJECT_KIND_UNSPECIFIED is a table.
func childKind(msg internalv1.ObjectKind) ObjectKind {
	if msg == internalv1.ObjectKind_OBJECT_KIND_UNSPECIFIED {
		return KindTable
	}
	return objectKind(msg)
}

// linkChildKind reports whether k is the kind of an object that can hold a
// LINK: a table, a Stream, or a Queue.
func linkChildKind(k ObjectKind) bool {
	return k == KindTable || k == KindStream || k == KindQueue
}

// columnOwnerKind reports whether k is the kind of an object that has
// columns: a table, a Stream, a Queue, or an Event.
func columnOwnerKind(k ObjectKind) bool {
	return linkChildKind(k) || k == KindEvent
}

// DecodeNameTarget decodes the value of a name key.
func DecodeNameTarget(value []byte) (NameTarget, error) {
	var msg internalv1.NameTarget
	if err := unmarshal(value, &msg); err != nil {
		return NameTarget{}, fmt.Errorf("decode the value of a name key: %w", err)
	}
	t := NameTarget{Kind: objectKind(msg.GetKind()), ID: ObjectID(msg.GetId())}
	if err := t.validate(); err != nil {
		return NameTarget{}, fmt.Errorf("decode the value of a name key: %w", err)
	}
	return t, nil
}

func (t NameTarget) validate() error {
	switch {
	case t.Kind < KindNamespace || t.Kind > KindEvent:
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
func NotFound(objectType dberr.ConstMsg, name dberr.Ident) error {
	fields := []dberr.FieldValue{dberr.FieldIdent(reasons.MetadataObjectName, name)}
	if fv, ok := ObjectTypeField(string(objectType)); ok {
		fields = append(fields, fv)
	}
	return dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the %s %s does not exist", KindWordsMsg(string(objectType)), name), fields...)
}

// NotFoundKind returns the OBJECT_NOT_FOUND error of the object of kind with
// the canonical name name.
func NotFoundKind(kind ObjectKind, name dberr.Ident) error {
	fields := []dberr.FieldValue{dberr.FieldIdent(reasons.MetadataObjectName, name)}
	if fv, ok := ObjectTypeField(kind.ObjectType()); ok {
		fields = append(fields, fv)
	}
	return dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the %s %s does not exist", dberr.IdentOf(kind), name), fields...)
}

// ObjectTypeField returns the MetadataObjectType field for objectType, one of
// the Object constants, and true. It returns false for any other value.
func ObjectTypeField(objectType string) (dberr.FieldValue, bool) {
	switch objectType {
	case ObjectSchema:
		return dberr.Field(reasons.MetadataObjectType, ObjectSchema), true
	case ObjectNominalType:
		return dberr.Field(reasons.MetadataObjectType, ObjectNominalType), true
	case ObjectTable:
		return dberr.Field(reasons.MetadataObjectType, ObjectTable), true
	case ObjectStream:
		return dberr.Field(reasons.MetadataObjectType, ObjectStream), true
	case ObjectQueue:
		return dberr.Field(reasons.MetadataObjectType, ObjectQueue), true
	case ObjectConsumer:
		return dberr.Field(reasons.MetadataObjectType, ObjectConsumer), true
	case ObjectSchedule:
		return dberr.Field(reasons.MetadataObjectType, ObjectSchedule), true
	case ObjectEvent:
		return dberr.Field(reasons.MetadataObjectType, ObjectEvent), true
	case ObjectColumn:
		return dberr.Field(reasons.MetadataObjectType, ObjectColumn), true
	case ObjectLink:
		return dberr.Field(reasons.MetadataObjectType, ObjectLink), true
	case ObjectIndex:
		return dberr.Field(reasons.MetadataObjectType, ObjectIndex), true
	case ObjectConstraint:
		return dberr.Field(reasons.MetadataObjectType, ObjectConstraint), true
	}
	return dberr.FieldValue{}, false
}

// KindWordsMsg returns the words of the kind of object objectType as a
// dberr.Msg.
func KindWordsMsg(objectType string) dberr.Msg {
	switch objectType {
	case ObjectSchema:
		return dberr.Sprintf("schema")
	case ObjectNominalType:
		return dberr.Sprintf("type")
	case ObjectTable:
		return dberr.Sprintf("table")
	case ObjectStream:
		return dberr.Sprintf("stream")
	case ObjectQueue:
		return dberr.Sprintf("queue")
	case ObjectConsumer:
		return dberr.Sprintf("consumer")
	case ObjectSchedule:
		return dberr.Sprintf("schedule")
	case ObjectEvent:
		return dberr.Sprintf("event")
	case ObjectColumn:
		return dberr.Sprintf("column")
	case ObjectLink:
		return dberr.Sprintf("link")
	case ObjectIndex:
		return dberr.Sprintf("index")
	case ObjectConstraint:
		return dberr.Sprintf("constraint")
	}
	return dberr.Sprintf("object")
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

// Named is an object of the catalog with the name of its namespace and its
// name.
type Named[T Descriptor] struct {
	Namespace, Name string
	NameIdent       dberr.Ident
	Def             T
}

// Listable is the type of the definitions of an object kind that ListObjects
// lists. The set is closed, and each type has one kind.
type Listable interface {
	*Table | *Event | *Stream | *Queue | *Consumer | *Schedule | *NominalType
	Descriptor
	listableKind() ObjectKind
}

func (*Table) listableKind() ObjectKind       { return KindTable }
func (*Event) listableKind() ObjectKind       { return KindEvent }
func (*Stream) listableKind() ObjectKind      { return KindStream }
func (*Queue) listableKind() ObjectKind       { return KindQueue }
func (*Consumer) listableKind() ObjectKind    { return KindConsumer }
func (*Schedule) listableKind() ObjectKind    { return KindSchedule }
func (*NominalType) listableKind() ObjectKind { return KindType }

// listableKind returns the kind of the objects that the definitions of type
// T belong to.
func listableKind[T Listable]() ObjectKind {
	var zero T
	return zero.listableKind()
}

// ListObjects returns the objects of the kind of T in the catalog that scan
// and get read, by namespace and then by name. A name of the kind whose
// object has no definition of type T fails.
func ListObjects[T Listable](scan Scan, get Get) ([]Named[T], error) {
	kind := listableKind[T]()
	var out []Named[T]
	err := scan.Names(NoNamespace, func(namespace string, ns NameTarget) error {
		if ns.Kind != KindNamespace {
			return nil
		}
		nsID, err := types.ParseName("schema", namespace)
		if err != nil {
			return &CorruptObjectError{
				Failure: CorruptInvalidSchemaName{NamespaceID: ns.ID},
				Cause:   err,
			}
		}
		return scan.Names(ns.ID, func(name string, target NameTarget) error {
			if target.Kind != kind {
				return nil
			}
			objID, nameErr := types.ParseName("object", name)
			d, found, err := get.Descriptor(target.ID)
			if err != nil {
				if ce, isCorrupt := errors.AsType[*CorruptObjectError](err); isCorrupt {
					if cd, isDesc := ce.Failure.(CorruptDescriptor); isDesc && !cd.Context.IsSome() {
						nameOpt := opt.None[types.ValidName]()
						if nameErr == nil {
							nameOpt = opt.Some(objID)
						}
						return &CorruptObjectError{
							Failure: CorruptDescriptor{
								ObjectID: cd.ObjectID,
								Context: opt.Some(CorruptObjectContext{
									Kind:   kind,
									Schema: nsID,
									Name:   nameOpt,
								}),
							},
							Cause: ce,
						}
					}
				}
				return err
			}
			def, ok := d.(T)
			if !found || !ok {
				nameOpt := opt.None[types.ValidName]()
				if nameErr == nil {
					nameOpt = opt.Some(objID)
				}
				return &CorruptObjectError{
					Failure: CorruptMissingDefinition{
						ObjectID: target.ID,
						Kind:     kind,
						Schema:   nsID,
						Name:     nameOpt,
					},
					Cause: fmt.Errorf("the name of the %s %d names no definition of a %s", kind, target.ID, kind),
				}
			}
			if nameErr != nil {
				return &CorruptObjectError{
					Failure: CorruptInvalidObjectName{
						NamespaceID: ns.ID,
						ObjectID:    target.ID,
						Kind:        kind,
						Schema:      nsID,
					},
					Cause: nameErr,
				}
			}
			out = append(out, Named[T]{Namespace: namespace, Name: name, NameIdent: dberr.Qualified(dberr.IdentOf(nsID), dberr.IdentOf(objID)), Def: def})
			return nil
		})
	})
	return out, err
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
