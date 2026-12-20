package outboxkey_test

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// FuzzDecodeOutboxKeys feeds arbitrary bytes to the decoders of the keys of
// EMIT ASYNC INTO, checking bounded allocation and that a key that one
// accepts is the encoding of what it returns.
func FuzzDecodeOutboxKeys(f *testing.F) {
	for _, k := range outboxMetaKeys() {
		key, err := outboxkey.EncodeOutboxMetaKey(k)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(key)
	}
	g := outboxkey.OutboxGroup{Src: keyspace.ForTenant(testTenantType, "a"), Target: 3}
	key, err := outboxkey.OutboxPayloadKey(5, g, outboxkey.OutboxPos{SourceLSN: 4})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(key)
	key, err = outboxkey.InboxDedupEventKey(g.Src, [16]byte{1})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(key)
	key, err = outboxkey.InboxDedupCutoffKey(g.Dst, 2, "shard_1")
	if err != nil {
		f.Fatal(err)
	}
	f.Add(key)
	key, err = outboxkey.RetiredDedupKey(5, g.Src, [16]byte{1})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(key)
	f.Add(keyspace.ControlStateKey())
	f.Fuzz(func(t *testing.T, data []byte) {
		n := len(data)
		{
			var k outboxkey.OutboxMetaKey
			var err error
			fuzzcheck.Alloc(t, n, func() { k, err = outboxkey.DecodeOutboxMetaKey(data) })
			if err == nil {
				checkCanonicalKey(t, "outbox_meta key", data, func() ([]byte, error) { return outboxkey.EncodeOutboxMetaKey(k) })
			}
			fuzzcheck.Alloc(t, n, func() { k, err = outboxkey.DecodeOutboxShardMetaKey(data) })
			if err == nil {
				checkCanonicalKey(t, "outbox_meta key of the shard", data, func() ([]byte, error) { return outboxkey.EncodeOutboxMetaKey(k) })
			}
		}
		{
			var tn keyspace.Tenant
			var rest []byte
			var err error
			fuzzcheck.Alloc(t, n, func() { tn, rest, err = outboxkey.DecodeOutboxMetaPrefix(data) })
			if err == nil {
				checkCanonicalPrefix(t, "outbox_meta prefix", data, rest, func() ([]byte, error) { return outboxkey.OutboxMetaPrefix(tn) })
			}
			fuzzcheck.Alloc(t, n, func() { tn, rest, err = outboxkey.DecodeInboxDedupPrefix(data) })
			if err == nil {
				checkCanonicalPrefix(t, "inbox_dedup prefix", data, rest, func() ([]byte, error) { return outboxkey.InboxDedupPrefix(tn) })
			}
		}
		{
			var hour uint64
			var tn keyspace.Tenant
			var rest []byte
			var err error
			fuzzcheck.Alloc(t, n, func() { hour, tn, rest, err = outboxkey.DecodeOutboxPayloadPrefix(data) })
			if err == nil {
				checkCanonicalPrefix(t, "outbox_payload prefix", data, rest, func() ([]byte, error) { return outboxkey.OutboxPayloadPrefix(hour, tn) })
			}
			fuzzcheck.Alloc(t, n, func() { hour, tn, rest, err = outboxkey.DecodeRetiredDedupPrefix(data) })
			if err == nil {
				checkCanonicalPrefix(t, "retired_dedup prefix", data, rest, func() ([]byte, error) { return outboxkey.RetiredDedupPrefix(hour, tn) })
			}
		}
		{
			var hour outboxkey.HourBucket
			var g outboxkey.OutboxGroup
			var pos outboxkey.OutboxPos
			var err error
			fuzzcheck.Alloc(t, n, func() { hour, g, pos, err = outboxkey.DecodeOutboxPayloadKey(data) })
			if err == nil {
				checkCanonicalKey(t, "outbox_payload key", data, func() ([]byte, error) { return outboxkey.OutboxPayloadKey(hour, g, pos) })
			}
		}
		{
			var k outboxkey.InboxDedupKey
			var err error
			fuzzcheck.Alloc(t, n, func() { k, err = outboxkey.DecodeInboxDedupKey(data) })
			if err == nil {
				checkCanonicalKey(t, "inbox_dedup key", data, func() ([]byte, error) {
					if k.Cutoff {
						return outboxkey.InboxDedupCutoffKey(k.Dst, k.Target, k.OriginShardID)
					}
					return outboxkey.InboxDedupEventKey(k.Dst, k.EventID)
				})
			}
		}
		{
			var hour outboxkey.HourBucket
			var tn keyspace.Tenant
			var id [16]byte
			var err error
			fuzzcheck.Alloc(t, n, func() { hour, tn, id, err = outboxkey.DecodeRetiredDedupKey(data) })
			if err == nil {
				checkCanonicalKey(t, "retired_dedup key", data, func() ([]byte, error) { return outboxkey.RetiredDedupKey(hour, tn, id) })
			}
		}
	})
}

// FuzzDecodeOutboxValues feeds arbitrary bytes to the decoders of the
// values of EMIT ASYNC INTO, checking bounded allocation, that a fixed
// value that one accepts is the encoding of what it returns, and that the
// encoding of a Protobuf value that one returns decodes to the same.
func FuzzDecodeOutboxValues(f *testing.F) {
	f.Add(outboxkey.EncodeOutboxStats(outboxkey.OutboxStats{Count: 1, Bytes: 2}))
	f.Add(outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{EmitHour: 1, EmittedAtMicros: outboxkey.MicrosPerHour}))
	f.Add(outboxkey.EncodeOutboxCount(3))
	f.Add(outboxkey.EncodeOutboxCutoff(outboxkey.OutboxCutoff{Epoch: 1, LSN: 2}))
	v, err := outboxkey.EncodeOutboxRetire(outboxkey.OutboxRetire{AckTimeMicros: 1, EventIDs: [][16]byte{{1}}})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(v)
	for _, m := range outboxGroupMetaSeeds() {
		v, err := outboxkey.EncodeOutboxGroupMeta(m)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(v)
	}
	for _, p := range outboxPayloadSeeds() {
		v, err := outboxkey.EncodeOutboxPayload(p)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(v)
	}
	f.Add(outboxPayloadWithHeaderField())
	f.Add(outboxPayloadOfEmptyHeaders())
	// Empty caused_by entries of 2 bytes each, at a count where the growth
	// of the slice in proto.Unmarshal allocates the most for each byte.
	f.Add(bytes.Repeat([]byte{0x42, 0x00}, 17750))
	f.Fuzz(func(t *testing.T, data []byte) {
		n := len(data)
		{
			var s outboxkey.OutboxStats
			var err error
			fuzzcheck.Alloc(t, n, func() { s, err = outboxkey.DecodeOutboxStats(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "counts of EMIT ASYNC INTO", data, outboxkey.EncodeOutboxStats(s))
			}
		}
		{
			var c uint64
			var err error
			fuzzcheck.Alloc(t, n, func() { c, err = outboxkey.DecodeOutboxCount(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "count of EMIT ASYNC INTO", data, outboxkey.EncodeOutboxCount(c))
			}
		}
		{
			var m ids.EpochMicros
			var err error
			fuzzcheck.Alloc(t, n, func() { m, err = outboxkey.DecodeDedupCommittedAt(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "commit time of a stored event", data, outboxkey.EncodeDedupCommittedAt(m))
			}
		}
		{
			var e outboxkey.OutboxEntry
			var err error
			fuzzcheck.Alloc(t, n, func() { e, err = outboxkey.DecodeOutboxEntry(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "event of EMIT ASYNC INTO", data, outboxkey.EncodeOutboxEntry(e))
			}
		}
		{
			var c outboxkey.OutboxCutoff
			var err error
			fuzzcheck.Alloc(t, n, func() { c, err = outboxkey.DecodeOutboxCutoff(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "cutoff of DROP OUTBOX", data, outboxkey.EncodeOutboxCutoff(c))
			}
		}
		{
			var r outboxkey.OutboxRetire
			var err error
			fuzzcheck.Alloc(t, n, func() { r, err = outboxkey.DecodeOutboxRetire(data) })
			if err == nil {
				checkCanonicalKey(t, "events to retire", data, func() ([]byte, error) { return outboxkey.EncodeOutboxRetire(r) })
			}
		}
		// A Protobuf message decodes into Go values that take more memory
		// than its bytes.
		{
			var m outboxkey.OutboxGroupMeta
			var err error
			fuzzcheck.AllocPerByte(t, n, 64, func() { m, err = outboxkey.DecodeOutboxGroupMeta(data) })
			if err == nil {
				checkStableOutboxValue(t, "group of EMIT ASYNC INTO", m, outboxkey.EncodeOutboxGroupMeta, outboxkey.DecodeOutboxGroupMeta)
			}
		}
		{
			var p outboxkey.OutboxPayload
			var err error
			// An entry of a repeated field can take 2 bytes, and
			// proto.Unmarshal allocates for each growth of its slice.
			fuzzcheck.AllocPerByte(t, n, 128, func() { p, err = outboxkey.DecodeOutboxPayload(data) })
			if err == nil {
				checkStableOutboxValue(t, "payload of EMIT ASYNC INTO", p, outboxkey.EncodeOutboxPayload, outboxkey.DecodeOutboxPayload)
			}
		}
	})
}

func checkCanonicalKey(t *testing.T, what string, data []byte, reencode func() ([]byte, error)) {
	t.Helper()
	again, err := reencode()
	if err != nil {
		t.Fatalf("%s: re-encode failed: %v", what, err)
	}
	fuzzcheck.SameBytes(t, what, data, again)
}

func checkCanonicalPrefix(t *testing.T, what string, data, rest []byte, reencode func() ([]byte, error)) {
	t.Helper()
	consumed := data[:len(data)-len(rest)]
	again, err := reencode()
	if err != nil {
		t.Fatalf("%s: re-encode failed: %v", what, err)
	}
	fuzzcheck.SameBytes(t, what, consumed, again)
}

// FuzzParseTargetIdent feeds arbitrary bytes to ParseTargetIdent, checking
// zero allocation and exact validation of catalog identifier segments.
func FuzzParseTargetIdent(f *testing.F) {
	f.Add([]byte(""))
	f.Add([]byte("a"))
	f.Add([]byte("_foo_1"))
	f.Add([]byte("1bad"))
	f.Add([]byte("Upper"))
	f.Add(bytes.Repeat([]byte("a"), 63))
	f.Add(bytes.Repeat([]byte("a"), 64))
	f.Fuzz(func(t *testing.T, data []byte) {
		s := string(data)
		var id outboxkey.TargetIdent
		var ok bool
		fuzzcheck.Alloc(t, 0, func() { id, ok = outboxkey.ParseTargetIdent(s) })
		wantOK := len(data) >= 1 && len(data) <= 63
		for i, c := range data {
			valid := ('a' <= c && c <= 'z') || c == '_' || (i > 0 && '0' <= c && c <= '9')
			if !valid {
				wantOK = false
				break
			}
		}
		if ok != wantOK {
			t.Fatalf("ParseTargetIdent(%q) ok=%t, want %t", s, ok, wantOK)
		}
		if ok && (id.String() != s || id.IdentName() != s) {
			t.Fatalf("ParseTargetIdent(%q) = (%q, %q), want %q", s, id.String(), id.IdentName(), s)
		}
	})
}
