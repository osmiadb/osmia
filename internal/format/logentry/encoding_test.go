package logentry_test

import (
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

// t0 is the leader time of the first entry of the tests.
var t0 = ids.StampOf(time.Date(2026, 11, 30, 9, 0, 0, 123456000, time.UTC))

func mustEncode(t *testing.T, e logentry.Entry) []byte {
	t.Helper()
	data, err := logentry.EncodeEntry(e)
	if err != nil {
		t.Fatalf("EncodeEntry: %v", err)
	}
	return data
}

func TestEncodeEntryAndDecodeEntryKeepTheEntry(t *testing.T) {
	cases := []struct {
		name string
		e    logentry.Entry
	}{
		{"no mutations", logentry.Entry{LeaderTime: t0}},
		{"every kind of mutation", logentry.Entry{LeaderTime: t0, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: []byte("k1"), Value: []byte("v1")},
			logentry.TableDelete{Key: []byte("k2")},
			logentry.TableDeleteRange{Lower: []byte("k3"), Upper: []byte("k4"), Elapsed: 15 * time.Minute},
			logentry.StreamAppend{Stream: 7, Position: 3, Events: [][]byte{[]byte("e1"), []byte("e2")}},
			logentry.StreamDelete{Stream: 7, Ranges: []logentry.StreamPosRange{{Start: 0, End: 2}}, Erase: true},
		}}},
		{"range deletion with max elapsed duration", logentry.Entry{LeaderTime: t0, Mutations: []logentry.Mutation{
			logentry.TableDeleteRange{Lower: []byte("a"), Upper: []byte("b"), Elapsed: time.Duration(math.MaxInt64)},
		}}},
		{"with catalog version and shard map epoch", logentry.Entry{
			LeaderTime:     t0,
			CatalogVersion: 99,
			ShardMapEpoch:  7,
			Mutations:      []logentry.Mutation{logentry.TablePut{Key: []byte("k1"), Value: []byte("v1")}},
		}},
		{"with ref LSN zero", logentry.Entry{
			LeaderTime: t0,
			RefLSN:     opt.Some(logentry.LSN(0)),
		}},
		{"with ref LSN set", logentry.Entry{
			LeaderTime: t0,
			RefLSN:     opt.Some(logentry.LSN(12345)),
		}},
		{"with TTL origin true and ref LSN unset", logentry.Entry{
			LeaderTime: t0,
			TTLOrigin:  true,
		}},
		{"with TTL origin true and ref LSN set", logentry.Entry{
			LeaderTime: t0,
			RefLSN:     opt.Some(logentry.LSN(77)),
			TTLOrigin:  true,
		}},
		{"with date different from stamp", logentry.Entry{
			LeaderTime: t0,
			Date:       opt.Some(t0.EpochMicros().Sub(ids.DurationMicrosOf(3 * time.Second))),
		}},
		{"with max catalog version and shard map epoch", logentry.Entry{
			LeaderTime:     t0,
			CatalogVersion: ^logentry.LSN(0),
			ShardMapEpoch:  ^ids.ShardMapEpoch(0),
			RefLSN:         opt.Some(^logentry.LSN(0)),
		}},
		{"a range deletion from the empty key", logentry.Entry{LeaderTime: t0, Mutations: []logentry.Mutation{
			logentry.TableDeleteRange{Upper: []byte{0}},
		}}},
		{"the earliest leader time", logentry.Entry{LeaderTime: ids.StampOf(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC))}},
		{"the latest leader time", logentry.Entry{LeaderTime: ids.StampOf(time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC))}},
	}
	for _, c := range cases {
		e := c.e
		t.Run(c.name, func(t *testing.T) {
			got, err := logentry.DecodeEntry(42, mustEncode(t, e))
			if err != nil {
				t.Fatalf("DecodeEntry: %v", err)
			}
			e.LSN = 42
			if got.LeaderTime != e.LeaderTime || got.Date != e.Date || got.LSN != e.LSN || got.CatalogVersion != e.CatalogVersion || got.ShardMapEpoch != e.ShardMapEpoch || got.RefLSN != e.RefLSN || got.TTLOrigin != e.TTLOrigin || !reflect.DeepEqual(got.Mutations, e.Mutations) {
				t.Errorf("DecodeEntry(EncodeEntry(e)) = %+v, want %+v", got, e)
			}
		})
	}
}

func TestEncodeEntryDoesNotEncodeTheLSN(t *testing.T) {
	a := mustEncode(t, logentry.Entry{LSN: 1, LeaderTime: t0})
	b := mustEncode(t, logentry.Entry{LSN: 2, LeaderTime: t0})
	if string(a) != string(b) {
		t.Errorf("the encodings of two entries that differ only in the LSN differ: %x and %x", a, b)
	}
}

func TestTTLOriginForwardCompatAndDistinctFromRefLSN(t *testing.T) {
	// Entry encoded without field 6 decodes with TTLOrigin false.
	oldBytes := marshal(t, &internalv1.Entry{
		LeaderTime: timestamppb.New(t0.Time()),
		RefLsn:     new(uint64(11)),
	})
	oldGot, err := logentry.DecodeEntry(1, oldBytes)
	if err != nil {
		t.Fatalf("DecodeEntry(old): %v", err)
	}
	if oldGot.TTLOrigin || oldGot.RefLSN != opt.Some(logentry.LSN(11)) {
		t.Fatalf("old decode = (TTLOrigin=%t, RefLSN=%v), want (false, Some(11))", oldGot.TTLOrigin, oldGot.RefLSN)
	}
	// Setting TTLOrigin does not alter RefLSN, and removing field 6 preserves
	// RefLSN (modeling an older binary skipping field 6).
	withTTL := mustEncode(t, logentry.Entry{LeaderTime: t0, RefLSN: opt.Some(logentry.LSN(11)), TTLOrigin: true})
	gotTTL, err := logentry.DecodeEntry(2, withTTL)
	if err != nil {
		t.Fatalf("DecodeEntry(withTTL): %v", err)
	}
	if !gotTTL.TTLOrigin || gotTTL.RefLSN != opt.Some(logentry.LSN(11)) {
		t.Fatalf("TTL decode = (TTLOrigin=%t, RefLSN=%v), want (true, Some(11))", gotTTL.TTLOrigin, gotTTL.RefLSN)
	}
	var stripped internalv1.Entry
	if err := proto.Unmarshal(withTTL, &stripped); err != nil {
		t.Fatal(err)
	}
	if !stripped.GetTtlOrigin() || stripped.RefLsn == nil || *stripped.RefLsn != 11 {
		t.Fatalf("wire entry mismatch: ttl_origin=%t ref_lsn=%v", stripped.GetTtlOrigin(), stripped.RefLsn)
	}
	stripped.TtlOrigin = false
	reserialized := marshal(t, &stripped)
	gotStripped, err := logentry.DecodeEntry(2, reserialized)
	if err != nil || gotStripped.TTLOrigin || gotStripped.RefLSN != opt.Some(logentry.LSN(11)) {
		t.Fatalf("stripped decode = (%+v, %v), want TTLOrigin=false RefLSN=Some(11)", gotStripped, err)
	}
}

func TestEncodeEntryRefusesAnEntryThatItCannotEncode(t *testing.T) {
	cases := []struct {
		name string
		e    logentry.Entry
	}{
		{"a nil mutation", logentry.Entry{LeaderTime: t0, Mutations: []logentry.Mutation{nil}}},
		{"a pointer to a mutation", logentry.Entry{LeaderTime: t0, Mutations: []logentry.Mutation{&logentry.TablePut{Key: []byte("k")}}}},
		{"a range deletion whose lower key is its upper key", logentry.Entry{LeaderTime: t0, Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: []byte("k"), Upper: []byte("k")}}}},
		{"a range deletion whose lower key is after its upper key", logentry.Entry{LeaderTime: t0, Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: []byte("l"), Upper: []byte("k")}}}},
		{"a range deletion with no upper key", logentry.Entry{LeaderTime: t0, Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: []byte("k")}}}},
		{"a range deletion with negative elapsed duration", logentry.Entry{LeaderTime: t0, Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: []byte("a"), Upper: []byte("b"), Elapsed: -time.Nanosecond}}}},
		{"a leader time before the year 1", logentry.Entry{LeaderTime: ids.StampOf(time.Date(0, 12, 31, 23, 59, 59, 0, time.UTC))}},
		{"a leader time after the year 9999", logentry.Entry{LeaderTime: ids.StampOf(time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC))}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if data, err := logentry.EncodeEntry(c.e); err == nil {
				t.Errorf("EncodeEntry = %x, want an error", data)
			}
		})
	}
}

func marshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	data, err := proto.Marshal(m)
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}
	return data
}

// reserved returns a mutation whose kind has the reserved field number n of
// Effect, which an earlier build used for a kind that this build removed.
func reserved(n protowire.Number) *internalv1.Effect {
	eff := &internalv1.Effect{}
	eff.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, n, protowire.BytesType), nil))
	return eff
}

func TestDecodeEntryRefusesDataThatIsNotAnEntryOfThisBuild(t *testing.T) {
	ts := timestamppb.New(t0.Time())
	// unknownKind is a mutation with only a field that this build does not
	// know: a kind of mutation that a later build added.
	unknownKind := &internalv1.Effect{}
	unknownKind.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, 1000, protowire.BytesType), []byte("a later kind")))
	cases := []struct {
		name string
		data []byte
		want string
		// unknown says that the error has ErrUnknownMutation in its chain.
		unknown bool
	}{{
		name: "bytes that are not Protobuf",
		data: []byte{0xff, 0xff, 0xff},
		want: "decode the entry at LSN 5",
	}, {
		name: "no leader time",
		data: marshal(t, &internalv1.Entry{}),
		want: "no leader time",
	}, {
		name: "a leader time after the year 9999",
		data: marshal(t, &internalv1.Entry{LeaderTime: &timestamppb.Timestamp{Seconds: 253402300800}}),
		want: "the leader time is not valid",
	}, {
		name:    "a mutation with no kind",
		data:    marshal(t, &internalv1.Entry{LeaderTime: ts, Effects: []*internalv1.Effect{{}}}),
		want:    "mutation 0 of 1 has a kind that this build does not know",
		unknown: true,
	}, {
		name: "a mutation of a kind that this build does not know",
		data: marshal(t, &internalv1.Entry{LeaderTime: ts, Effects: []*internalv1.Effect{
			{Kind: &internalv1.Effect_TableDelete{TableDelete: &internalv1.TableDelete{Key: []byte("k")}}},
			unknownKind,
		}}),
		want:    "mutation 1 of 2 has a kind that this build does not know",
		unknown: true,
	}, {
		name:    "a mutation of a reserved kind",
		data:    marshal(t, &internalv1.Entry{LeaderTime: ts, Effects: []*internalv1.Effect{reserved(5), reserved(6), reserved(7), reserved(9)}}),
		want:    "mutation 0 of 4 has a kind that this build does not know",
		unknown: true,
	}, {
		name: "a range deletion whose lower key is its upper key",
		data: marshal(t, &internalv1.Entry{LeaderTime: ts, Effects: []*internalv1.Effect{
			{Kind: &internalv1.Effect_TableDeleteRange{TableDeleteRange: &internalv1.TableDeleteRange{Lower: []byte("k"), Upper: []byte("k")}}},
		}}),
		want: "not before the upper key",
	}, {
		name: "a range deletion whose lower key is after its upper key",
		data: marshal(t, &internalv1.Entry{LeaderTime: ts, Effects: []*internalv1.Effect{
			{Kind: &internalv1.Effect_TableDeleteRange{TableDeleteRange: &internalv1.TableDeleteRange{Lower: []byte("l"), Upper: []byte("k")}}},
		}}),
		want: "not before the upper key",
	}, {
		name: "a range deletion with empty bounds",
		data: marshal(t, &internalv1.Entry{LeaderTime: ts, Effects: []*internalv1.Effect{
			{Kind: &internalv1.Effect_TableDeleteRange{TableDeleteRange: &internalv1.TableDeleteRange{}}},
		}}),
		want: "not before the upper key",
	}, {
		name: "a range deletion with elapsed_nanos above max int64",
		data: marshal(t, &internalv1.Entry{LeaderTime: ts, Effects: []*internalv1.Effect{
			{Kind: &internalv1.Effect_TableDeleteRange{TableDeleteRange: &internalv1.TableDeleteRange{Lower: []byte("a"), Upper: []byte("b"), ElapsedNanos: math.MaxInt64 + 1}}},
		}}),
		want: "elapsed_nanos",
	}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e, err := logentry.DecodeEntry(5, c.data)
			if err == nil {
				t.Fatalf("DecodeEntry = %+v, want an error", e)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Errorf("DecodeEntry error = %q, want it to contain %q", err, c.want)
			}
			if got := errors.Is(err, logentry.ErrUnknownMutation); got != c.unknown {
				t.Errorf("errors.Is(%q, ErrUnknownMutation) = %t, want %t", err, got, c.unknown)
			}
		})
	}
}
