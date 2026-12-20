package history

import (
	"encoding/json/v2"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
)

func TestAssertJSONRoundTripAndValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		in   Assert
		want string
	}{
		{"matched only", Assert{Matched: opt.Some(CountBound{Op: AssertEq, N: 1})}, `{"matched":{"op":"eq","n":1}}`},
		{"changed only", Assert{Changed: opt.Some(CountBound{Op: AssertMin, N: 2})}, `{"changed":{"op":"min","n":2}}`},
		{"both axes", Assert{Matched: opt.Some(CountBound{Op: AssertMax, N: 5}), Changed: opt.Some(CountBound{Op: AssertEq, N: 0})}, `{"matched":{"op":"max","n":5},"changed":{"op":"eq","n":0}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			data, err := json.Marshal(tc.in)
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			if string(data) != tc.want {
				t.Errorf("Marshal = %s, want %s", data, tc.want)
			}
			var got Assert
			if err := json.Unmarshal(data, &got); err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			if got != tc.in {
				t.Errorf("round trip = %+v, want %+v", got, tc.in)
			}
			st := Step{SQL: "UPDATE t SET x = 1", Assert: opt.Some(tc.in)}
			stData, err := json.Marshal(st)
			if err != nil {
				t.Fatalf("Marshal Step: %v", err)
			}
			var stGot Step
			if err := json.Unmarshal(stData, &stGot); err != nil {
				t.Fatalf("Unmarshal Step: %v", err)
			}
			if stGot.Assert != st.Assert {
				t.Errorf("Step.Assert round trip = %+v, want %+v", stGot.Assert, st.Assert)
			}
		})
	}

	var empty Step
	data, err := json.Marshal(Step{SQL: "SELECT 1"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "assert") {
		t.Errorf("omitted Assert marshaled as %s", data)
	}
	if err := json.Unmarshal(data, &empty); err != nil || empty.Assert.IsSome() {
		t.Errorf("Unmarshal omitted Assert = (%+v, %v), want None", empty.Assert, err)
	}

	for name, bad := range map[string]string{
		"empty":                     `{}`,
		"legacy shape":              `{"kind":"eq","n":1}`,
		"unknown field":             `{"matched":{"op":"eq","n":1},"extra":2}`,
		"null matched":              `{"matched":null}`,
		"null matched with changed": `{"matched":null,"changed":{"op":"eq","n":1}}`,
		"null op":                   `{"matched":{"op":null,"n":1}}`,
		"null n":                    `{"matched":{"op":"eq","n":null}}`,
		"bad op":                    `{"matched":{"op":"gt","n":1}}`,
		"missing op":                `{"changed":{"n":1}}`,
		"missing n":                 `{"changed":{"op":"eq"}}`,
		"bound extra":               `{"changed":{"op":"eq","n":1,"x":2}}`,
	} {
		t.Run("reject_"+name, func(t *testing.T) {
			t.Parallel()
			var got Assert
			if err := json.Unmarshal([]byte(bad), &got); err == nil {
				t.Errorf("Unmarshal(%s) succeeded as %+v, want error", bad, got)
			}
		})
	}
}
