package check

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"
)

func TestDiffSerialAndResponsesVerifyEmits(t *testing.T) {
	const (
		id1 = "0194f000-0000-7000-8000-000000000001"
		id2 = "0194f000-0000-7000-8000-000000000002"
		v4  = "0194f000-0000-4000-8000-000000000001"
	)
	base := func() *history.Response {
		return &history.Response{
			Emits: []history.EmitResult{
				{EventID: id1, Seq: 1, Receipt: "rcpt-run-1"},
				{Ignored: true},
			},
		}
	}
	serialMatch := func() *history.Response {
		return &history.Response{
			Emits: []history.EmitResult{
				{EventID: id2, Seq: 1, Receipt: "rcpt-serial-1"},
				{Ignored: true},
			},
		}
	}

	if d := DiffResponses(base(), base(), nil); d != "" {
		t.Fatalf("diffResponses on identical response = %q, want empty", d)
	}
	if d := diffSerial(base(), serialMatch(), nil); d != "" {
		t.Fatalf("diffSerial on valid regenerated EventID/Receipt = %q, want empty", d)
	}
	if d := DiffResponses(base(), serialMatch(), nil); !strings.Contains(d, "event_id") {
		t.Fatalf("diffResponses on regenerated EventID = %q, want event_id mismatch", d)
	}
	sameIDDiffRcpt := base()
	sameIDDiffRcpt.Emits[0].Receipt = "rcpt-other"
	if d := DiffResponses(base(), sameIDDiffRcpt, nil); !strings.Contains(d, "receipt") {
		t.Fatalf("diffResponses on different Receipt = %q, want receipt mismatch", d)
	}

	for _, tc := range []struct {
		name   string
		mutate func(*history.Response)
		want   string
	}{
		{"tampered emit count", func(r *history.Response) { r.Emits = r.Emits[:1] }, "emits"},
		{"tampered Seq", func(r *history.Response) { r.Emits[0].Seq = 2 }, "seq"},
		{"tampered Ignored", func(r *history.Response) { r.Emits[1] = history.EmitResult{EventID: id2, Seq: 2} }, "ignored"},
		{"missing Receipt", func(r *history.Response) { r.Emits[0].Receipt = "" }, "receipt"},
		{"spurious Receipt", func(r *history.Response) { r.Emits[1].Receipt = "extra" }, "receipt"},
		{"non-v7 EventID", func(r *history.Response) { r.Emits[0].EventID = v4 }, "UUIDv7"},
		{"empty EventID on non-ignored", func(r *history.Response) { r.Emits[0].EventID = "" }, "UUIDv7"},
		{"non-empty EventID on ignored", func(r *history.Response) { r.Emits[1].EventID = id2 }, "ignored emit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := serialMatch()
			tc.mutate(got)
			if d := diffSerial(base(), got, nil); !strings.Contains(d, tc.want) {
				t.Errorf("diffSerial(%s) = %q, want substring %q", tc.name, d, tc.want)
			}
			gotExact := base()
			tc.mutate(gotExact)
			if d := DiffResponses(base(), gotExact, nil); d == "" {
				t.Errorf("DiffResponses(%s) = empty, want mismatch", tc.name)
			}
		})
	}
}
