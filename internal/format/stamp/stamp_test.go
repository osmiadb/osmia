package stamp

import (
	"bytes"
	"cmp"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func testHistory(t testing.TB, seed byte, num ids.HistoryNumber) ids.DatabaseHistory {
	t.Helper()
	var dbRaw [ids.DatabaseIDSize]byte
	var histRaw [ids.HistoryIDSize]byte
	for i := range dbRaw {
		dbRaw[i] = seed + byte(i) + 1
	}
	for i := range histRaw {
		histRaw[i] = seed ^ byte(0xa5+i)
		if histRaw[i] == 0 {
			histRaw[i] = 1
		}
	}
	dbID, err := ids.DatabaseIDFromBytes(dbRaw[:])
	if err != nil {
		t.Fatal(err)
	}
	histID, err := ids.HistoryIDFromBytes(histRaw[:])
	if err != nil {
		t.Fatal(err)
	}
	dh, err := ids.NewDatabaseHistory(dbID, num, histID)
	if err != nil {
		t.Fatal(err)
	}
	return dh
}

func testKeyBytes(seed byte) [SigningKeySize]byte {
	var raw [SigningKeySize]byte
	for i := range raw {
		v := seed + byte(i*17+31)
		if v == 0 {
			v = 0x5a
		}
		raw[i] = v
	}
	return raw
}

func mustKey(t testing.TB, raw [SigningKeySize]byte) SigningKey {
	t.Helper()
	k, err := DecodeSigningKey(raw[:])
	if err != nil {
		t.Fatalf("DecodeSigningKey: %v", err)
	}
	return k
}

func TestEncodeParseVerifyAndZeroRejections(t *testing.T) {
	dh := testHistory(t, 1, 1)
	rawKey := testKeyBytes(7)
	key := mustKey(t, rawKey)

	// Mutating the source slice after DecodeSigningKey must not alter the key.
	copied := rawKey
	kMut, err := DecodeSigningKey(copied[:])
	if err != nil {
		t.Fatalf("DecodeSigningKey(copied): %v", err)
	}
	clear(copied[:])
	if got := kMut.Bytes(); got != rawKey {
		t.Fatalf("SigningKey mutated after caller cleared slice")
	}

	// Reject zero-length, wrong-length, and all-zero signing keys.
	var zeroKey [SigningKeySize]byte
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{"nil", nil},
		{"short", rawKey[:31]},
		{"long", append(append([]byte(nil), rawKey[:]...), 9)},
		{"zero", zeroKey[:]},
	} {
		if _, err := DecodeSigningKey(tc.raw); err == nil {
			t.Errorf("DecodeSigningKey(%s) unexpectedly succeeded", tc.name)
		}
	}

	// Reject zero-value SigningKey and zero-value Parsed at every entry point.
	var emptyKey SigningKey
	if got := emptyKey.Bytes(); got != zeroKey {
		t.Fatalf("zero SigningKey.Bytes() = %x, want zeros", got)
	}
	if _, err := Encode(dh, emptyKey, 42); err == nil {
		t.Fatal("Encode accepted zero SigningKey")
	}
	if _, err := Encode(ids.DatabaseHistory{}, key, 42); err == nil {
		t.Fatal("Encode accepted zero DatabaseHistory")
	}

	var emptyParsed Parsed
	if emptyParsed.Valid() {
		t.Fatal("zero Parsed.Valid() = true, want false")
	}
	if emptyParsed.DatabaseHistory() != (ids.DatabaseHistory{}) {
		t.Fatalf("zero Parsed.DatabaseHistory() = %v, want zero", emptyParsed.DatabaseHistory())
	}
	if _, err := emptyParsed.Verify(key); err == nil {
		t.Fatal("zero Parsed.Verify succeeded")
	}

	// Round-trip across boundaries and verify prefix/length/tamper rejections.
	tok, err := Encode(dh, key, 123456789)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if len(tok) != EncodedLen {
		t.Fatalf("len(tok) = %d, want %d", len(tok), EncodedLen)
	}
	p, err := Parse(tok)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if !p.Valid() || p.DatabaseHistory() != dh {
		t.Fatalf("Parsed = (valid=%v, history=%v), want (true, %v)", p.Valid(), p.DatabaseHistory(), dh)
	}
	if _, err := p.Verify(emptyKey); err == nil {
		t.Fatal("Verify accepted zero SigningKey")
	}
	got, err := p.Verify(key)
	if err != nil || got != 123456789 {
		t.Fatalf("Verify = (%d, %v), want (123456789, nil)", got, err)
	}
	forgedValidFalse := p
	forgedValidFalse.valid = false
	if _, err := forgedValidFalse.Verify(key); err == nil {
		t.Fatal("Verify accepted Parsed with valid=false even when history and HMAC matched")
	}

	// Wrong key fails Verify.
	otherKey := mustKey(t, testKeyBytes(99))
	if _, err := p.Verify(otherKey); err == nil {
		t.Fatal("Verify succeeded with wrong key")
	}

	// Tampered history, stamp, or signature fails Verify.
	for _, idx := range []int{historyOff, stampOff, macOff, EncodedLen - 1} {
		b := []byte(tok)
		if b[idx] == '0' {
			b[idx] = '1'
		} else {
			b[idx] = '0'
		}
		tp, perr := Parse(string(b))
		if perr != nil {
			t.Fatalf("Parse tampered at %d: %v", idx, perr)
		}
		if _, verr := tp.Verify(key); verr == nil {
			t.Fatalf("Verify succeeded on stamp tampered at %d", idx)
		}
	}

	// Lexical rejections: wrong length, wrong prefix, uppercase hex, non-hex, zero history components.
	badPrefix := "s2." + tok[3:]
	badUpper := tok[:EncodedLen-1] + "A"
	if tok[EncodedLen-1] == 'A' {
		badUpper = tok[:EncodedLen-1] + "B"
	}
	badChar := tok[:stampOff] + "g" + tok[stampOff+1:]
	zeroHist := "s1." + strings.Repeat("0", ids.DatabaseHistorySize*2) + tok[stampOff:]
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{"empty", ""},
		{"short", tok[:EncodedLen-1]},
		{"long", tok + "0"},
		{"prefix", badPrefix},
		{"upper_hex", badUpper},
		{"non_hex", badChar},
		{"zero_history", zeroHist},
	} {
		if _, err := Parse(tc.raw); err == nil {
			t.Errorf("Parse(%s) unexpectedly succeeded", tc.name)
		}
	}

	// Different histories produce different 83-byte prefixes.
	dh2 := testHistory(t, 1, 2)
	tok2, err := Encode(dh2, key, 123456789)
	if err != nil {
		t.Fatal(err)
	}
	if tok[:PrefixLen] == tok2[:PrefixLen] {
		t.Fatal("different histories shared the same 83-byte prefix")
	}
}

func TestAfterStampRangeBoundaries(t *testing.T) {
	if MinStamp != ids.Stamp(math.MinInt64/1000) {
		t.Fatalf("MinStamp = %d, want %d", MinStamp, int64(math.MinInt64/1000))
	}
	if MaxStamp != ids.Stamp(math.MaxInt64/1000) {
		t.Fatalf("MaxStamp = %d, want %d", MaxStamp, int64(math.MaxInt64/1000))
	}
	if MaxAfterStamp != MaxStamp-1 {
		t.Fatalf("MaxAfterStamp = %d, want %d", MaxAfterStamp, MaxStamp-1)
	}
	for _, okVal := range []ids.Stamp{MinStamp, MinStamp + 1, -1, 0, 1, MaxAfterStamp - 1, MaxAfterStamp} {
		if err := CheckAfterStampRange(okVal); err != nil {
			t.Errorf("CheckAfterStampRange(%d) failed: %v", okVal, err)
		}
	}
	for _, badVal := range []ids.Stamp{math.MinInt64, MinStamp - 1, MaxAfterStamp + 1, MaxStamp, math.MaxInt64} {
		if err := CheckAfterStampRange(badVal); err == nil {
			t.Errorf("CheckAfterStampRange(%d) unexpectedly succeeded", badVal)
		}
	}
}

func TestStampOrderIsomorphismAndPrefix(t *testing.T) {
	dh := testHistory(t, 33, 5)
	key := mustKey(t, testKeyBytes(42))

	fixed := []ids.Stamp{
		math.MinInt64,
		MinStamp - 1,
		MinStamp,
		MinStamp + 1,
		-1_000_000,
		-2,
		-1,
		0,
		1,
		2,
		1_000_000,
		MaxAfterStamp - 1,
		MaxAfterStamp,
		MaxStamp,
		math.MaxInt64,
	}
	rng := rand.New(rand.NewPCG(0x61a1, 0x2689))
	samples := make([]ids.Stamp, 0, len(fixed)+10_200)
	samples = append(samples, fixed...)
	for range 10_200 {
		samples = append(samples, ids.Stamp(rng.Uint64()))
	}

	type sampleEntry struct {
		s   ids.Stamp
		enc string
	}
	var refPrefix string
	entries := make([]sampleEntry, len(samples))
	for i, s := range samples {
		tok, err := Encode(dh, key, s)
		if err != nil {
			t.Fatalf("Encode(%d): %v", s, err)
		}
		if i == 0 {
			refPrefix = tok[:PrefixLen]
		} else if tok[:PrefixLen] != refPrefix {
			t.Fatalf("prefix mismatch for stamp %d: got %q, want %q", s, tok[:PrefixLen], refPrefix)
		}
		p, err := Parse(tok)
		if err != nil {
			t.Fatalf("Parse(%d): %v", s, err)
		}
		got, err := p.Verify(key)
		if err != nil || got != s {
			t.Fatalf("Verify(%d) = (%d, %v)", s, got, err)
		}
		entries[i] = sampleEntry{s: s, enc: tok}
	}

	// Verify exact order isomorphism across 10,000+ unsorted pairs and across
	// every adjacent pair after sorting by stamp.
	for i := range len(entries) - 1 {
		a, b := entries[i], entries[i+1]
		if got, want := cmp.Compare(a.enc, b.enc), cmp.Compare(a.s, b.s); got != want {
			t.Fatalf("random pair order mismatch for (%d, %d): ascii cmp=%d, stamp cmp=%d", a.s, b.s, got, want)
		}
	}
	slices.SortFunc(entries, func(a, b sampleEntry) int {
		return cmp.Compare(a.s, b.s)
	})
	for i := range len(entries) - 1 {
		a, b := entries[i], entries[i+1]
		if got, want := cmp.Compare(a.enc, b.enc), cmp.Compare(a.s, b.s); got != want {
			t.Fatalf("adjacent order mismatch for (%d, %d): ascii cmp=%d, stamp cmp=%d", a.s, b.s, got, want)
		}
	}
}

func TestSigningKeyRedaction(t *testing.T) {
	raw := [SigningKeySize]byte{
		0xde, 0xad, 0xbe, 0xef, 0xca, 0xfe, 0xba, 0xbe,
		0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88,
		0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x10,
		0x21, 0x32, 0x43, 0x54, 0x65, 0x76, 0x87, 0x98,
	}
	key := mustKey(t, raw)

	type exportedWrap struct {
		Key SigningKey
	}
	type unexportedWrap struct {
		key SigningKey
	}
	optKey := opt.Some(key)

	forbidden := []string{
		hex.EncodeToString(raw[:]),
		hex.EncodeToString(raw[:4]),
		hex.EncodeToString(raw[SigningKeySize-4:]),
		strconv.Itoa(int(raw[0])) + " " + strconv.Itoa(int(raw[1])) + " " + strconv.Itoa(int(raw[2])),
		string(raw[:8]),
	}
	verbs := []string{"%v", "%+v", "%#v", "%s", "%x", "%d"}
	targets := []struct {
		name string
		val  any
	}{
		{"direct", key},
		{"exported_field", exportedWrap{Key: key}},
		{"unexported_field", unexportedWrap{key: key}},
		{"opt_val", optKey},
	}

	for _, target := range targets {
		for _, verb := range verbs {
			out := fmt.Sprintf(verb, target.val)
			if target.name == "direct" && out != "[REDACTED]" {
				t.Errorf("fmt.Sprintf(%q, direct SigningKey) = %q, want [REDACTED]", verb, out)
			}
			for _, secret := range forbidden {
				if bytes.Contains([]byte(out), []byte(secret)) {
					t.Errorf("fmt.Sprintf(%q, %s) leaked key fragment %q in %q", verb, target.name, secret, out)
				}
			}
		}
	}
}

func TestGenerateSigningKey(t *testing.T) {
	var zero [SigningKeySize]byte
	prevBytes := testKeyBytes(0x11)
	nextBytes := testKeyBytes(0x22)
	prevKey := mustKey(t, prevBytes)

	joinChunks := func(chunks ...[SigningKeySize]byte) io.Reader {
		var buf bytes.Buffer
		for _, c := range chunks {
			buf.Write(c[:])
		}
		return &buf
	}

	if _, err := GenerateSigningKey(nil, opt.None[SigningKey]()); err == nil {
		t.Fatal("GenerateSigningKey(nil) succeeded")
	}
	if _, err := GenerateSigningKey(joinChunks(nextBytes), opt.Some(SigningKey{})); err == nil {
		t.Fatal("GenerateSigningKey with zero exclude succeeded")
	}
	if _, err := GenerateSigningKey(bytes.NewReader(nextBytes[:SigningKeySize-1]), opt.None[SigningKey]()); err == nil {
		t.Fatal("GenerateSigningKey with short read succeeded")
	}
	if _, err := GenerateSigningKey(joinChunks(zero, zero, zero, zero), opt.None[SigningKey]()); err == nil {
		t.Fatal("GenerateSigningKey with 4 zero chunks succeeded")
	}
	if _, err := GenerateSigningKey(joinChunks(prevBytes, prevBytes, prevBytes, prevBytes), opt.Some(prevKey)); err == nil {
		t.Fatal("GenerateSigningKey with 4 excluded chunks succeeded")
	}

	for _, tc := range []struct {
		name    string
		r       io.Reader
		exclude opt.Val[SigningKey]
		want    [SigningKeySize]byte
	}{
		{"first_valid", joinChunks(nextBytes), opt.None[SigningKey](), nextBytes},
		{"retry_after_zeros", joinChunks(zero, zero, zero, nextBytes), opt.None[SigningKey](), nextBytes},
		{"retry_after_excluded", joinChunks(prevBytes, nextBytes), opt.Some(prevKey), nextBytes},
		{"retry_after_excluded_three_times", joinChunks(prevBytes, prevBytes, prevBytes, nextBytes), opt.Some(prevKey), nextBytes},
		{"retry_mixed_zero_and_excluded", joinChunks(zero, prevBytes, zero, nextBytes), opt.Some(prevKey), nextBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := GenerateSigningKey(tc.r, tc.exclude)
			if err != nil {
				t.Fatalf("GenerateSigningKey(%s): %v", tc.name, err)
			}
			if got.Bytes() != tc.want {
				t.Fatalf("GenerateSigningKey(%s) = %x, want %x", tc.name, got.Bytes(), tc.want)
			}
		})
	}
}

func TestIdentitySignVerifyAndRedaction(t *testing.T) {
	dh1 := testHistory(t, 1, 1)
	dh2 := testHistory(t, 1, 2)
	rawKey := [SigningKeySize]byte{
		0xde, 0xad, 0xbe, 0xef, 0xca, 0xfe, 0xba, 0xbe,
		0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88,
		0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x10,
		0x21, 0x32, 0x43, 0x54, 0x65, 0x76, 0x87, 0x98,
	}
	key1 := mustKey(t, rawKey)
	key2 := mustKey(t, testKeyBytes(99))

	// Zero and half-set constructions are rejected.
	if _, err := NewIdentity(ids.DatabaseHistory{}, key1); err == nil {
		t.Fatal("NewIdentity accepted zero DatabaseHistory")
	}
	if _, err := NewIdentity(dh1, SigningKey{}); err == nil {
		t.Fatal("NewIdentity accepted zero SigningKey")
	}
	var zeroID Identity
	if zeroID.Valid() || zeroID.History() != (ids.DatabaseHistory{}) || zeroID.SigningKey().Bytes() != ([SigningKeySize]byte{}) {
		t.Fatalf("zero Identity exposed non-zero state: valid=%v hist=%v", zeroID.Valid(), zeroID.History())
	}
	if _, err := zeroID.Sign(1); err == nil {
		t.Fatal("zero Identity.Sign succeeded")
	}
	if _, err := zeroID.Verify(Parsed{}); err == nil {
		t.Fatal("zero Identity.Verify succeeded")
	}

	id, err := NewIdentity(dh1, key1)
	if err != nil {
		t.Fatalf("NewIdentity: %v", err)
	}
	if !id.Valid() || id.History() != dh1 || id.SigningKey().Bytes() != rawKey {
		t.Fatalf("NewIdentity accessors mismatch")
	}

	tok, err := id.Sign(12345)
	if err != nil {
		t.Fatalf("id.Sign: %v", err)
	}
	parsed, err := Parse(tok)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := id.Verify(parsed); err != nil || got != 12345 {
		t.Fatalf("id.Verify(valid) = (%d, %v), want (12345, nil)", got, err)
	}
	if _, err := id.Verify(Parsed{}); !errors.Is(err, ErrInvalidStamp) {
		t.Fatalf("id.Verify(zero) = %v, want ErrInvalidStamp", err)
	}
	// History mismatch takes precedence over signature mismatch even when signed
	// with a different key.
	wrongHistOtherKeyTok, err := Encode(dh2, key2, 12345)
	if err != nil {
		t.Fatal(err)
	}
	wrongHistOtherKeyParsed, err := Parse(wrongHistOtherKeyTok)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := id.Verify(wrongHistOtherKeyParsed); !errors.Is(err, ErrHistoryMismatch) {
		t.Fatalf("id.Verify(wrong history + wrong key) = %v, want ErrHistoryMismatch", err)
	}
	wrongHistActiveKeyTok, err := Encode(dh2, key1, 12345)
	if err != nil {
		t.Fatal(err)
	}
	wrongHistActiveKeyParsed, err := Parse(wrongHistActiveKeyTok)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := id.Verify(wrongHistActiveKeyParsed); !errors.Is(err, ErrHistoryMismatch) {
		t.Fatalf("id.Verify(wrong history + active key) = %v, want ErrHistoryMismatch", err)
	}
	badSigTok, err := Encode(dh1, key2, 12345)
	if err != nil {
		t.Fatal(err)
	}
	badSigParsed, err := Parse(badSigTok)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := id.Verify(badSigParsed); !errors.Is(err, ErrSignatureMismatch) {
		t.Fatalf("id.Verify(bad signature) = %v, want ErrSignatureMismatch", err)
	}

	// Formatting Identity directly, inside structs, or inside opt.Val never
	// leaks secret bytes.
	type exportedWrap struct {
		ID Identity
	}
	type unexportedWrap struct {
		id Identity
	}
	forbidden := []string{
		hex.EncodeToString(rawKey[:]),
		hex.EncodeToString(rawKey[:4]),
		hex.EncodeToString(rawKey[SigningKeySize-4:]),
		strconv.Itoa(int(rawKey[0])) + " " + strconv.Itoa(int(rawKey[1])) + " " + strconv.Itoa(int(rawKey[2])),
		string(rawKey[:8]),
	}
	verbs := []string{"%v", "%+v", "%#v", "%s", "%x", "%d"}
	for _, target := range []struct {
		name string
		val  any
	}{
		{"direct", id},
		{"exported_field", exportedWrap{ID: id}},
		{"unexported_field", unexportedWrap{id: id}},
		{"opt_val", opt.Some(id)},
	} {
		for _, verb := range verbs {
			out := fmt.Sprintf(verb, target.val)
			if target.name == "direct" && out != "[REDACTED]" {
				t.Errorf("fmt.Sprintf(%q, direct Identity) = %q, want [REDACTED]", verb, out)
			}
			for _, secret := range forbidden {
				if bytes.Contains([]byte(out), []byte(secret)) {
					t.Errorf("fmt.Sprintf(%q, %s) leaked key fragment %q in %q", verb, target.name, secret, out)
				}
			}
		}
	}
}

func TestStampParseZeroAllocs(t *testing.T) {
	dh := testHistory(t, 12, 3)
	key := mustKey(t, testKeyBytes(88))
	valid, err := Encode(dh, key, 999999)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name    string
		raw     string
		wantErr bool
	}{
		{"valid", valid, false},
		{"short", valid[:EncodedLen-1], true},
		{"long", valid + "0", true},
		{"prefix", "s2." + valid[3:], true},
		{"upper_hex", valid[:EncodedLen-1] + "A", true},
		{"non_hex", valid[:stampOff] + "z" + valid[stampOff+1:], true},
	}
	for _, tc := range cases {
		allocs := testing.AllocsPerRun(100, func() {
			p, perr := Parse(tc.raw)
			if (perr != nil) != tc.wantErr {
				t.Fatalf("Parse(%s) err=%v, wantErr=%v", tc.name, perr, tc.wantErr)
			}
			if !tc.wantErr && !p.Valid() {
				t.Fatalf("Parse(%s) returned invalid Parsed", tc.name)
			}
		})
		if allocs != 0 {
			t.Errorf("Parse(%s) allocated %.2f times per run, want 0", tc.name, allocs)
		}
	}
}

func TestStampParseInputLengthWorkScaling(t *testing.T) {
	sizes := workmeter.Sizes{Small: EncodedLen, Large: 16384}
	for _, pass := range []string{"cold", "warm"} {
		workmeter.Check(t, pass+" stamp.Parse oversized rejection", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			raw := "s1." + strings.Repeat("a", n-4) + "Z"
			if pass == "warm" {
				if _, _, err := parse(raw); err == nil {
					t.Fatalf("warmup parse(len=%d) succeeded", n)
				}
			}
			_, inspected, err := parse(raw)
			if err == nil {
				t.Fatalf("%s parse(len=%d) unexpectedly succeeded", pass, n)
			}
			if inspected == 0 {
				t.Fatalf("%s parse(len=%d) inspected 0 bytes", pass, n)
			}
			if n == sizes.Large && inspected > 1 {
				t.Fatalf("%s parse(len=%d) inspected %d bytes, want bounded length check", pass, n, inspected)
			}
			return inspected
		})
	}
}
