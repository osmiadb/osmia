package checkcore

import (
	"bytes"
	"slices"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// IsStreamKey reports whether key is a key of the state of the Streams: of
// the kinds stream_event, stream_meta, and stream_end.
func IsStreamKey(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && (k == keys.StreamEvent || k == keys.StreamMeta || k == keys.StreamEnd)
}

// IsStreamRange reports whether the range r deletes keys of the state of the
// Streams.
func IsStreamRange(r logentry.TableDeleteRange) bool {
	for _, k := range []keys.Kind{keys.StreamEvent, keys.StreamMeta, keys.StreamEnd} {
		if bytes.Compare(r.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), r.Upper) < 0 {
			return true
		}
	}
	return false
}

// IsDescriptorKey reports whether key is the key of a definition of an
// object of the catalog.
func IsDescriptorKey(key []byte) bool { return bytes.HasPrefix(key, keys.Descriptor.Tag()) }

// DroppedObject returns the object whose definition the delete of key
// deletes. ok is false for another key.
func DroppedObject(key []byte) (catalog.ObjectID, bool) {
	if !IsDescriptorKey(key) {
		return 0, false
	}
	id, err := catalog.DecodeDescriptorKey(key)
	return id, err == nil
}

// IsConsumerKey reports whether key is a key of the state of the Consumers.
func IsConsumerKey(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && k == keys.ConsumerState
}

// IsConsumerRange reports whether the range r deletes keys of the state of
// the Consumers.
func IsConsumerRange(r logentry.TableDeleteRange) bool {
	k := keys.ConsumerState
	return bytes.Compare(r.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), r.Upper) < 0
}

var outboxKinds = []keys.Kind{keys.OutboxMeta, keys.OutboxPayload, keys.InboxDedup, keys.RetiredDedup}

// IsOutboxKey reports whether key is an outbox event key or operational control
// state key.
func IsOutboxKey(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && (slices.Contains(outboxKinds, k) || k == keys.ControlState)
}

// IsOutboxRange reports whether r deletes any outbox key range.
func IsOutboxRange(r logentry.TableDeleteRange) bool {
	for _, k := range outboxKinds {
		if bytes.Compare(r.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), r.Upper) < 0 {
			return true
		}
	}
	return false
}

// IsAuthKey reports whether key is an auth catalog key (0x0d..0x11).
func IsAuthKey(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && (k == keys.Role || k == keys.Grant || k == keys.Token || k == keys.Issuer || k == keys.TokenHash)
}
