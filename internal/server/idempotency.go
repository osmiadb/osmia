package server

import (
	"cmp"
	"context"
	"crypto/sha256"
	"fmt"
	"math"
	"slices"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/durationpb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

// The rule of an idempotency key: 1 to keyMaxBytes bytes, each a printable
// ASCII character, from the space to the tilde.
const keyMaxBytes = 255

// The TTL of the record of an idempotency key: ttlDefault when the request
// omits it, and from ttlMin to ttlMax otherwise.
const (
	ttlDefault = time.Hour
	ttlMin     = time.Second
	ttlMax     = 7 * 24 * time.Hour
)

// idempotencyKey returns the idempotency key key and the TTL ttl of a request
// of the message message, such as ExecuteTxRequest, as the leader uses them.
// ok is false when the request has no key. It fails with INVALID_VALUE when
// the key breaks the rule of idempotency keys, or the TTL is not a valid
// duration in its range, and with INVALID_REQUEST when the request has a
// TTL with no key.
func idempotencyKey(key string, ttl *durationpb.Duration, message dberr.ConstMsg) (_ string, _ time.Duration, ok bool, err error) {
	msg := dberr.Sprintf(message)
	if key == "" {
		if ttl != nil {
			return "", 0, false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the field idempotency_ttl of %s has a value, and the field idempotency_key is empty; a TTL needs a key", msg))
		}
		return "", 0, false, nil
	}
	if len(key) > keyMaxBytes {
		return "", 0, false, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field idempotency_key of %s has %d bytes, more than the limit of %d bytes of an idempotency key", msg, len(key), keyMaxBytes))
	}
	for i := range len(key) {
		if c := key[i]; c < ' ' || c > '~' {
			return "", 0, false, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field idempotency_key of %s has a byte at the position %d that is not a printable ASCII character; an idempotency key has only the characters from the space to the tilde", msg, i))
		}
	}
	d := ttlDefault
	if ttl != nil {
		if ttl.CheckValid() != nil {
			return "", 0, false, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field idempotency_ttl of %s is not a valid duration", msg))
		}
		d = ttl.AsDuration()
		if d < ttlMin || d > ttlMax {
			return "", 0, false, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field idempotency_ttl of %s is %s, outside the range of %s to %s", msg, durationMsg(d), durationMsg(ttlMin), durationMsg(ttlMax)))
		}
	}
	return key, d, true, nil
}

// durationMsg formats d using Go's duration syntax without passing a raw string.
func durationMsg(d time.Duration) dberr.Msg {
	if d == 0 {
		return dberr.Sprintf("0s")
	}
	neg := d < 0
	var u uint64
	if neg {
		u = uint64(-d)
	} else {
		u = uint64(d)
	}
	sign := dberr.Sprintf("")
	if neg {
		sign = dberr.Sprintf("-")
	}
	if u < uint64(time.Second) {
		switch {
		case u < uint64(time.Microsecond):
			return dberr.Sprintf("%s%dns", sign, u)
		case u < uint64(time.Millisecond):
			return dberr.Sprintf("%s%sµs", sign, fracMsg(u, uint64(time.Microsecond), 3))
		default:
			return dberr.Sprintf("%s%sms", sign, fracMsg(u, uint64(time.Millisecond), 6))
		}
	}
	sec := u / uint64(time.Second)
	ns := u % uint64(time.Second)
	if sec < 60 {
		return dberr.Sprintf("%s%ss", sign, fracMsg(u, uint64(time.Second), 9))
	}
	m := sec / 60
	sec %= 60
	if m < 60 {
		return dberr.Sprintf("%s%dm%ss", sign, m, fracMsg(sec*uint64(time.Second)+ns, uint64(time.Second), 9))
	}
	h := m / 60
	m %= 60
	return dberr.Sprintf("%s%dh%dm%ss", sign, h, m, fracMsg(sec*uint64(time.Second)+ns, uint64(time.Second), 9))
}

func fracMsg(u, unit uint64, prec int) dberr.Msg {
	whole := u / unit
	rem := u % unit
	if rem == 0 {
		return dberr.Sprintf("%d", whole)
	}
	for prec > 0 && rem%10 == 0 {
		rem /= 10
		prec--
	}
	return dberr.Sprintf("%d.%0*d", whole, prec, rem)
}

// batchIdempotency returns the idempotency key of the batch req, whose
// fence_token has the digest fence, with the hash of req and the functions that record and replay its response res.
// It returns nil when req has no key, and fails as idempotencyKey does.
func batchIdempotency(req *osmiav1.ExecuteTxRequest, fence fencetoken.Digest, res **osmiav1.ExecuteTxResponse) (*queryprocessor.Idempotency, error) {
	key, ttl, ok, err := idempotencyKey(req.GetIdempotencyKey(), req.GetIdempotencyTtl(), "ExecuteTxRequest")
	if err != nil || !ok {
		return nil, err
	}
	return &queryprocessor.Idempotency{
		Key:  key,
		TTL:  ttl,
		Hash: requestHash(req.ProtoReflect(), fence),
		Response: func() ([]byte, error) {
			return recordBytes(*res)
		},
		Replay: func(response []byte) error {
			r := &osmiav1.ExecuteTxResponse{}
			if err := proto.Unmarshal(response, r); err != nil {
				return fmt.Errorf("decode the first response of the record of an idempotency key: %w", err)
			}
			r.Replayed = true
			*res = r
			return nil
		},
	}, nil
}

// catalogIdempotency returns the idempotency key of the catalog transaction
// req, as batchIdempotency returns the key of a batch, with the functions
// that record and replay its response res.
func catalogIdempotency(req *osmiav1.ExecuteCatalogTxRequest, res **osmiav1.ExecuteCatalogTxResponse) (*queryprocessor.Idempotency, error) {
	key, ttl, ok, err := idempotencyKey(req.GetIdempotencyKey(), req.GetIdempotencyTtl(), "ExecuteCatalogTxRequest")
	if err != nil || !ok {
		return nil, err
	}
	return &queryprocessor.Idempotency{
		Key:  key,
		TTL:  ttl,
		Hash: requestHash(req.ProtoReflect(), fencetoken.Digest{}),
		Response: func() ([]byte, error) {
			return recordBytes(*res)
		},
		Replay: func(response []byte) error {
			r := &osmiav1.ExecuteCatalogTxResponse{}
			if err := proto.Unmarshal(response, r); err != nil {
				return fmt.Errorf("decode the first response of the record of an idempotency key: %w", err)
			}
			r.Replayed = true
			*res = r
			return nil
		},
	}, nil
}

// recordBytes returns the Protobuf encoding of the response m that the record
// of an idempotency key keeps. The encoding writes the entries of a map,
// such as the metadata of a RowError, in the order of their keys, so that
// the bytes of the record depend only on the response.
func recordBytes(m proto.Message) ([]byte, error) {
	return proto.MarshalOptions{Deterministic: true}.Marshal(m)
}

// requestHash returns the SHA-256 hash of the canonical bytes of the request
// m without its fields tag and fence_token, and then, when fence is the
// digest of a token, the field fence_token with the digest in place of the
// token. Two requests with the same fields and values have the same hash,
// so the hash compares two requests. The hash reads no fence_token: the DB
// keeps a fence token only as its digest.
//
// The canonical bytes are the Protobuf encoding of m with each field in the
// order of the field numbers, each element of a repeated field as its own
// field, the entries of a map in the order of their keys, each message in
// the canonical bytes, and no unknown field. They depend only on the fields
// and on the Protobuf wire format, and not on the order in which a version
// of the Protobuf library writes the fields. So a record that a server of
// one version wrote compares with a request that a server of the next
// version reads, within the TTL of the record. A field that a later version
// adds is absent from the requests of the clients that do not set it, and
// does not change their hash.
func requestHash(m protoreflect.Message, fence fencetoken.Digest) [sha256.Size]byte {
	b := appendCanonical(nil, m, "tag", "fence_token")
	if fd := m.Descriptor().Fields().ByName("fence_token"); fd != nil && fence.Has() {
		sum := fence.Sum()
		b = protowire.AppendTag(b, fd.Number(), protowire.BytesType)
		b = protowire.AppendBytes(b, sum[:])
	}
	return sha256.Sum256(b)
}

// appendCanonical appends the canonical bytes of the message m without its
// fields skip to b.
func appendCanonical(b []byte, m protoreflect.Message, skip ...protoreflect.Name) []byte {
	fields := m.Descriptor().Fields()
	sorted := make([]protoreflect.FieldDescriptor, 0, fields.Len())
	for i := range fields.Len() {
		if fd := fields.Get(i); !slices.Contains(skip, fd.Name()) && m.Has(fd) {
			sorted = append(sorted, fd)
		}
	}
	slices.SortFunc(sorted, func(a, b protoreflect.FieldDescriptor) int { return cmp.Compare(a.Number(), b.Number()) })
	for _, fd := range sorted {
		v := m.Get(fd)
		switch {
		case fd.IsList():
			list := v.List()
			for i := range list.Len() {
				b = appendField(b, fd.Number(), fd, list.Get(i))
			}
		case fd.IsMap():
			b = appendMap(b, fd, v.Map())
		default:
			b = appendField(b, fd.Number(), fd, v)
		}
	}
	return b
}

// appendMap appends the entries of the map field fd with the value m to b,
// in the order of their keys, each as a message with the key in field 1 and
// the value in field 2.
func appendMap(b []byte, fd protoreflect.FieldDescriptor, m protoreflect.Map) []byte {
	keys := make([]protoreflect.MapKey, 0, m.Len())
	m.Range(func(k protoreflect.MapKey, _ protoreflect.Value) bool {
		keys = append(keys, k)
		return true
	})
	slices.SortFunc(keys, compareMapKeys)
	for _, k := range keys {
		entry := appendField(nil, 1, fd.MapKey(), k.Value())
		entry = appendField(entry, 2, fd.MapValue(), m.Get(k))
		b = protowire.AppendTag(b, fd.Number(), protowire.BytesType)
		b = protowire.AppendBytes(b, entry)
	}
	return b
}

// compareMapKeys orders two keys of one map: a key of a map is a bool, an
// integer, or a string.
func compareMapKeys(a, b protoreflect.MapKey) int {
	switch x := a.Interface().(type) {
	case bool:
		return cmp.Compare(boolOrder(x), boolOrder(b.Bool()))
	case int32, int64:
		return cmp.Compare(a.Int(), b.Int())
	case uint32, uint64:
		return cmp.Compare(a.Uint(), b.Uint())
	}
	return cmp.Compare(a.String(), b.String())
}

// boolOrder puts false before true.
func boolOrder(v bool) int {
	if v {
		return 1
	}
	return 0
}

// appendField appends the value v of the field fd as the field number to b,
// in the wire type of the kind of fd.
func appendField(b []byte, number protoreflect.FieldNumber, fd protoreflect.FieldDescriptor, v protoreflect.Value) []byte {
	switch fd.Kind() {
	case protoreflect.BoolKind:
		b = protowire.AppendTag(b, number, protowire.VarintType)
		return protowire.AppendVarint(b, protowire.EncodeBool(v.Bool()))
	case protoreflect.EnumKind:
		b = protowire.AppendTag(b, number, protowire.VarintType)
		return protowire.AppendVarint(b, uint64(int64(v.Enum())))
	case protoreflect.Int32Kind, protoreflect.Int64Kind:
		b = protowire.AppendTag(b, number, protowire.VarintType)
		return protowire.AppendVarint(b, uint64(v.Int()))
	case protoreflect.Sint32Kind, protoreflect.Sint64Kind:
		b = protowire.AppendTag(b, number, protowire.VarintType)
		return protowire.AppendVarint(b, protowire.EncodeZigZag(v.Int()))
	case protoreflect.Uint32Kind, protoreflect.Uint64Kind:
		b = protowire.AppendTag(b, number, protowire.VarintType)
		return protowire.AppendVarint(b, v.Uint())
	case protoreflect.Fixed32Kind:
		b = protowire.AppendTag(b, number, protowire.Fixed32Type)
		return protowire.AppendFixed32(b, uint32(v.Uint()))
	case protoreflect.Sfixed32Kind:
		b = protowire.AppendTag(b, number, protowire.Fixed32Type)
		return protowire.AppendFixed32(b, uint32(v.Int()))
	case protoreflect.FloatKind:
		b = protowire.AppendTag(b, number, protowire.Fixed32Type)
		return protowire.AppendFixed32(b, math.Float32bits(float32(v.Float())))
	case protoreflect.Fixed64Kind:
		b = protowire.AppendTag(b, number, protowire.Fixed64Type)
		return protowire.AppendFixed64(b, v.Uint())
	case protoreflect.Sfixed64Kind:
		b = protowire.AppendTag(b, number, protowire.Fixed64Type)
		return protowire.AppendFixed64(b, uint64(v.Int()))
	case protoreflect.DoubleKind:
		b = protowire.AppendTag(b, number, protowire.Fixed64Type)
		return protowire.AppendFixed64(b, math.Float64bits(v.Float()))
	case protoreflect.StringKind:
		b = protowire.AppendTag(b, number, protowire.BytesType)
		return protowire.AppendString(b, v.String())
	case protoreflect.BytesKind:
		b = protowire.AppendTag(b, number, protowire.BytesType)
		return protowire.AppendBytes(b, v.Bytes())
	case protoreflect.MessageKind, protoreflect.GroupKind:
		b = protowire.AppendTag(b, number, protowire.BytesType)
		return protowire.AppendBytes(b, appendCanonical(nil, v.Message()))
	}
	panic(fmt.Sprintf("the field %s has the kind %s, which the Protobuf wire format does not have", fd.FullName(), fd.Kind()))
}

// fingerprintMaxBytes is the limit of the size of the field
// idempotency_fingerprint of BeginTx.
const fingerprintMaxBytes = 64

// interactiveIdempotency returns the idempotency key of the interactive
// transaction that b begins, with the hash of b without its tag, and with
// the functions that record its response, committed, and replay the first
// response to replayed, with the catalog version of its snapshot in the
// header of the response of ctx. It returns nil when b has no key, and fails as
// idempotencyKey does. A fingerprint over fingerprintMaxBytes fails with
// INVALID_VALUE, and a fingerprint with no key with INVALID_REQUEST. The
// messages name the size of the fingerprint alone, as its bytes can be a
// value of the data of the client.
func interactiveIdempotency(ctx context.Context, b *osmiav1.BeginTx, fence fencetoken.Digest, replayed, committed **osmiav1.CommitTxResult) (*queryprocessor.InteractiveKey, error) {
	key, ttl, ok, err := idempotencyKey(b.GetIdempotencyKey(), b.GetIdempotencyTtl(), "BeginTx")
	if err != nil {
		return nil, err
	}
	switch fp := len(b.GetIdempotencyFingerprint()); {
	case fp > fingerprintMaxBytes:
		return nil, dberr.New(reasons.InvalidValue, fmt.Sprintf("the field idempotency_fingerprint of BeginTx has %d bytes, more than the limit of %d bytes", fp, fingerprintMaxBytes))
	case fp > 0 && !ok:
		return nil, dberr.New(reasons.InvalidRequest, "the field idempotency_fingerprint of BeginTx has a value, and the field idempotency_key is empty; a fingerprint needs a key")
	}
	if !ok {
		return nil, nil
	}
	return &queryprocessor.InteractiveKey{
		Key:  key,
		TTL:  ttl,
		Hash: requestHash(b.ProtoReflect(), fence),
		Response: func() ([]byte, error) {
			return recordBytes(*committed)
		},
		Replay: func(response []byte, catalogVersion queryprocessor.LSN) error {
			r := &osmiav1.CommitTxResult{}
			if err := proto.Unmarshal(response, r); err != nil {
				return fmt.Errorf("decode the first response of the record of an idempotency key: %w", err)
			}
			r.Replayed = true
			*replayed = r
			setCatalogVersionHeader(ctx, uint64(catalogVersion))
			return nil
		},
	}, nil
}
