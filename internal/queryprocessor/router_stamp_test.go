package queryprocessor

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestSignAndVerifyStampWithIdentity(t *testing.T) {
	newIdentity := func(number ids.HistoryNumber, seed byte) stamp.Identity {
		dbID, err := ids.DatabaseIDFromBytes([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
		if err != nil {
			t.Fatal(err)
		}
		histID, err := ids.HistoryIDFromBytes([]byte{16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1})
		if err != nil {
			t.Fatal(err)
		}
		history, err := ids.NewDatabaseHistory(dbID, number, histID)
		if err != nil {
			t.Fatal(err)
		}
		var raw [stamp.SigningKeySize]byte
		raw[0] = seed
		key, err := stamp.DecodeSigningKey(raw[:])
		if err != nil {
			t.Fatal(err)
		}
		id, err := stamp.NewIdentity(history, key)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	active := newIdentity(1, 1)
	parsedFrom := func(id stamp.Identity) stamp.Parsed {
		token, err := signStampWith(opt.Some(id), 42)
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := stamp.Parse(token)
		if err != nil {
			t.Fatal(err)
		}
		return parsed
	}

	none := opt.None[stamp.Identity]()
	if _, err := signStampWith(none, 42); err == nil {
		t.Error("signStampWith without an identity succeeded")
	}
	if _, err := verifyStampWith(none, parsedFrom(active)); err == nil {
		t.Error("verifyStampWith without an identity succeeded")
	}

	for _, tc := range []struct {
		name   string
		parsed stamp.Parsed
		want   opt.Val[reasons.Error]
	}{
		{"valid", parsedFrom(active), opt.None[reasons.Error]()},
		{"zero_parsed", stamp.Parsed{}, opt.Some(reasons.InvalidValue)},
		{"other_history_and_key", parsedFrom(newIdentity(2, 2)), opt.Some(reasons.WatermarkInvalid)},
		{"wrong_signature", parsedFrom(newIdentity(1, 2)), opt.Some(reasons.InvalidValue)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := verifyStampWith(opt.Some(active), tc.parsed)
			want, fails := tc.want.Get()
			if !fails {
				if err != nil || got != 42 {
					t.Fatalf("verifyStampWith = (%d, %v), want (42, nil)", got, err)
				}
				return
			}
			if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != want {
				t.Fatalf("verifyStampWith = %v, want %v", err, want)
			}
		})
	}
}
