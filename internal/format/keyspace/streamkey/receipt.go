package streamkey

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
)

// A receipt names one event to a later request that settles it: a
// scheduled event to CANCEL, or a delivery of an event to a Consumer. It is
// self-routing: it holds the tenant of the event, so a request finds the
// shard of the event from the receipt alone.
//
// The bytes of a receipt are, in this order: the version of the format (1
// byte, 0x01), the tenant type ID of the event (8 bytes, 0 for an event with
// no tenant), the kind (1 byte), the object ID (8 bytes), the event ID (16
// bytes), the seek epoch (8 bytes), the token (8 bytes), the flags (1 byte),
// the bytes of the tenant ID, and the CRC-32C of all the bytes before it (4
// bytes). The numbers are in big endian order. The flag 0x01 says that the
// event has a tenant, and then the tenant type ID is not 0. The tenant ID is all the bytes between the flags and
// the CRC: it is empty for an event with no tenant, and not empty for an
// event with a tenant. The string of a receipt is these bytes in base64url
// with no padding.

// ReceiptKind is the kind of a receipt.
type ReceiptKind byte

// The kinds of the receipts.
const (
	// ReceiptScheduled is the receipt of a scheduled event. Its object ID is
	// the ID of the Stream of the event, and its seek epoch is 0.
	ReceiptScheduled ReceiptKind = 0x01
	// ReceiptDelivery is the receipt of a delivery of an event to a
	// Consumer.
	ReceiptDelivery ReceiptKind = 0x02
)

// The parts of the format of a receipt.
const (
	receiptVersion   byte = 0x01
	receiptHasTenant byte = 0x01
	// receiptFixed is the number of the bytes before the tenant ID.
	receiptFixed = 1 + 8 + 1 + 8 + 16 + 8 + 8 + 1
	receiptCRC   = 4
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// ReceiptToken holds the opaque token of a receipt. It has no String or
// LogValue method so a receipt token cannot be formatted directly into an
// error or log line.
type ReceiptToken struct {
	v uint64
}

// NewReceiptToken wraps v as a ReceiptToken.
func NewReceiptToken(v uint64) ReceiptToken { return ReceiptToken{v: v} }

// Raw returns the token value.
func (t ReceiptToken) Raw() uint64 { return t.v }

// SeekEpoch is the SEEK epoch of a Consumer for a tenant. It increases on
// each SEEK so receipts from before the SEEK are rejected.
type SeekEpoch uint64

// Receipt is what a receipt holds.
type Receipt struct {
	Kind      ReceiptKind
	ObjectID  ids.ObjectID
	EventID   [16]byte
	SeekEpoch SeekEpoch
	Token     ReceiptToken
	// Tenant is the tenant of the event.
	Tenant keyspace.Tenant
}

// ErrReceipt is in the chain of the error of DecodeReceipt for a string that
// is not a receipt.
var ErrReceipt = errors.New("the string is not a receipt")

// EncodeReceipt returns the string of the receipt r. It fails when the kind
// of r has no meaning, or when r has a tenant with an empty tenant ID or a
// tenant type ID that is not valid.
func EncodeReceipt(r Receipt) (string, error) {
	if r.Kind != ReceiptScheduled && r.Kind != ReceiptDelivery {
		return "", fmt.Errorf("encode a receipt: the kind %d has no meaning", r.Kind)
	}
	id, has := r.Tenant.ID()
	if has && id == "" {
		return "", errors.New("encode a receipt: the event has a tenant with an empty tenant ID")
	}
	if has {
		if err := keyenc.CheckTenantTypeID(r.Tenant.TypeID()); err != nil {
			return "", fmt.Errorf("encode a receipt: %w", err)
		}
	}
	b := make([]byte, 0, receiptFixed+len(id)+receiptCRC)
	b = append(b, receiptVersion)
	b = binary.BigEndian.AppendUint64(b, uint64(r.Tenant.TypeID()))
	b = append(b, byte(r.Kind))
	b = binary.BigEndian.AppendUint64(b, uint64(r.ObjectID))
	b = append(b, r.EventID[:]...)
	b = binary.BigEndian.AppendUint64(b, uint64(r.SeekEpoch))
	b = binary.BigEndian.AppendUint64(b, r.Token.Raw())
	var flags byte
	if has {
		flags |= receiptHasTenant
	}
	b = append(append(b, flags), id...)
	b = binary.BigEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// DecodeReceipt reads a string that EncodeReceipt made. It fails with
// ErrReceipt in the chain when s is not such a string: when it is not
// base64url with no padding, its CRC does not match, its version, kind, or
// flags have no meaning, or its tenant type ID or tenant ID does not agree
// with its flags.
func DecodeReceipt(s string) (Receipt, error) {
	b, err := base64.RawURLEncoding.Strict().DecodeString(s)
	// The decoder skips the bytes \r and \n, which no receipt has.
	if err != nil || base64.RawURLEncoding.EncodedLen(len(b)) != len(s) {
		return Receipt{}, fmt.Errorf("%w: it is not base64url with no padding", ErrReceipt)
	}
	if len(b) < receiptFixed+receiptCRC {
		return Receipt{}, fmt.Errorf("%w: it has %d bytes, and a receipt has at least %d", ErrReceipt, len(b), receiptFixed+receiptCRC)
	}
	body, sum := b[:len(b)-receiptCRC], b[len(b)-receiptCRC:]
	if crc32.Checksum(body, castagnoli) != binary.BigEndian.Uint32(sum) {
		return Receipt{}, fmt.Errorf("%w: its checksum does not match", ErrReceipt)
	}
	if body[0] != receiptVersion {
		return Receipt{}, fmt.Errorf("%w: its version %d has no meaning", ErrReceipt, body[0])
	}
	typeID := ids.TenantTypeID(binary.BigEndian.Uint64(body[1:]))
	r := Receipt{
		Kind:      ReceiptKind(body[9]),
		ObjectID:  ids.ObjectID(binary.BigEndian.Uint64(body[10:])),
		EventID:   [16]byte(body[18:34]),
		SeekEpoch: SeekEpoch(binary.BigEndian.Uint64(body[34:])),
		Token:     NewReceiptToken(binary.BigEndian.Uint64(body[42:])),
	}
	if r.Kind != ReceiptScheduled && r.Kind != ReceiptDelivery {
		return Receipt{}, fmt.Errorf("%w: its kind %d has no meaning", ErrReceipt, r.Kind)
	}
	flags, id := body[50], body[receiptFixed:]
	switch {
	case flags&^receiptHasTenant != 0:
		return Receipt{}, fmt.Errorf("%w: its flags %#x have a bit with no meaning", ErrReceipt, flags)
	case flags&receiptHasTenant == 0 && len(id) != 0:
		return Receipt{}, fmt.Errorf("%w: it has %d bytes of a tenant ID and no tenant", ErrReceipt, len(id))
	case flags&receiptHasTenant == 0 && typeID != ids.NoTenantType:
		return Receipt{}, fmt.Errorf("%w: it has the tenant type ID %d and no tenant", ErrReceipt, typeID)
	case flags&receiptHasTenant != 0 && len(id) == 0:
		return Receipt{}, fmt.Errorf("%w: it has a tenant with an empty tenant ID", ErrReceipt)
	case flags&receiptHasTenant != 0:
		if err := keyenc.CheckTenantTypeID(typeID); err != nil {
			return Receipt{}, fmt.Errorf("%w: %w", ErrReceipt, err)
		}
		r.Tenant = keyspace.ForTenant(typeID, string(id))
	}
	return r, nil
}
