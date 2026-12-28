package admission

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) {
	os.Exit(leakcheck.Run(m))
}

func testToken(t *testing.T, b byte) fencetoken.Digest {
	t.Helper()
	raw, err := fencetoken.GenerateFenceToken(bytes.NewReader(bytes.Repeat([]byte{b}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	d, err := fencetoken.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestDecideExhaustive(t *testing.T) {
	ta := testToken(t, 1)
	tb := testToken(t, 2)
	var none fencetoken.Digest
	unauthErr := errors.New("unauth")
	deniedErr := ErrRecordedReplayDenied()

	recUnfenced := idempotency.Record{Kind: idempotency.RecordOfExecuteTx, Hash: [sha256.Size]byte{1}}
	recFencedA := idempotency.Record{Kind: idempotency.RecordOfExecuteTx, Fenced: true, Fence: ta.Sum(), Hash: [sha256.Size]byte{1}}

	fences := []struct {
		name string
		f    CurrentFence
	}{
		{"zero_invalid", CurrentFence{}},
		{"no_tenant", NoTenant()},
		{"unfenced_none", Unfenced(none)},
		{"unfenced_ta", Unfenced(ta)},
		{"fenced_a_none", Fenced(ta.Sum(), none)},
		{"fenced_a_ta", Fenced(ta.Sum(), ta)},
		{"fenced_a_tb", Fenced(ta.Sum(), tb)},
	}
	keys := []struct {
		name string
		k    KeyLookup
	}{
		{"no_record", NoRecord{}},
		{"expired", Expired{RawLen: 42}},
		{"rec_unfenced_same_allowed", Recorded{Record: recUnfenced, SameRequest: true, Auth: ReplayAuthAllowed()}},
		{"rec_unfenced_same_denied", Recorded{Record: recUnfenced, SameRequest: true, Auth: ReplayAuthDenied(deniedErr)}},
		{"rec_unfenced_same_unauth", Recorded{Record: recUnfenced, SameRequest: true, Auth: ReplayAuthUnauth(unauthErr)}},
		{"rec_unfenced_diff_allowed", Recorded{Record: recUnfenced, SameRequest: false, Auth: ReplayAuthAllowed()}},
		{"rec_fenced_a_same_allowed", Recorded{Record: recFencedA, SameRequest: true, Auth: ReplayAuthAllowed()}},
		{"rec_fenced_a_same_denied", Recorded{Record: recFencedA, SameRequest: true, Auth: ReplayAuthDenied(deniedErr)}},
		{"rec_fenced_a_diff_allowed", Recorded{Record: recFencedA, SameRequest: false, Auth: ReplayAuthAllowed()}},
	}
	for _, p := range []Probe{ProbeAlways, ProbeRecordedOnly} {
		for _, fc := range fences {
			for _, kc := range keys {
				got := Decide(kc.k, fc.f, p)
				switch kc.name {
				case "no_record":
					if p == ProbeRecordedOnly {
						if r, ok := got.(Run); !ok || r.ReplacedBytes != 0 {
							t.Errorf("Decide(%s,%s,%d) = %#v, want Run{0}", kc.name, fc.name, p, got)
						}
					} else if _, ok := got.(NeedProbe); !ok {
						t.Errorf("Decide(%s,%s,%d) = %#v, want NeedProbe", kc.name, fc.name, p, got)
					}
				case "expired":
					if p == ProbeRecordedOnly {
						if r, ok := got.(Run); !ok || r.ReplacedBytes != 42 {
							t.Errorf("Decide(%s,%s,%d) = %#v, want Run{42}", kc.name, fc.name, p, got)
						}
					} else if _, ok := got.(NeedProbe); !ok {
						t.Errorf("Decide(%s,%s,%d) = %#v, want NeedProbe", kc.name, fc.name, p, got)
					}
				case "rec_unfenced_same_unauth":
					if r, ok := got.(Refuse); !ok || !errors.Is(r.Err, unauthErr) {
						t.Errorf("Decide(%s,%s,%d) = %#v, want Refuse{unauthErr}", kc.name, fc.name, p, got)
					}
				case "rec_unfenced_same_allowed":
					wantReplay := fc.name == "no_tenant" || fc.name == "unfenced_none" || fc.name == "fenced_a_ta"
					if wantReplay {
						if _, ok := got.(Replay); !ok {
							t.Errorf("Decide(%s,%s,%d) = %#v, want Replay", kc.name, fc.name, p, got)
						}
					} else if _, ok := got.(NeedProbe); !ok {
						t.Errorf("Decide(%s,%s,%d) = %#v, want NeedProbe", kc.name, fc.name, p, got)
					}
				case "rec_fenced_a_same_allowed":
					wantReplay := fc.name == "no_tenant" || fc.name == "unfenced_none" || fc.name == "fenced_a_ta" || fc.name == "unfenced_ta"
					if wantReplay {
						if _, ok := got.(Replay); !ok {
							t.Errorf("Decide(%s,%s,%d) = %#v, want Replay", kc.name, fc.name, p, got)
						}
					} else if _, ok := got.(NeedProbe); !ok {
						t.Errorf("Decide(%s,%s,%d) = %#v, want NeedProbe", kc.name, fc.name, p, got)
					}
				default:
					if _, ok := got.(NeedProbe); !ok {
						t.Errorf("Decide(%s,%s,%d) = %#v, want NeedProbe", kc.name, fc.name, p, got)
					}
				}
			}
		}
	}
	if got := Decide(nil, NoTenant(), ProbeAlways); got == nil {
		t.Fatal("nil KeyLookup must return Refuse")
	} else if r, ok := got.(Refuse); !ok || r.Err == nil {
		t.Fatalf("nil KeyLookup = %#v, want Refuse", got)
	}
}

func TestBeforeFenceStep(t *testing.T) {
	ta := testToken(t, 1)
	tb := testToken(t, 2)
	recA := idempotency.Record{Kind: idempotency.RecordOfExecuteTx, Fenced: true, Fence: ta.Sum()}
	bindErr := errors.New("bind fail")
	deniedErr := ErrRecordedReplayDenied()

	cases := []struct {
		name    string
		key     KeyLookup
		fence   CurrentFence
		bindErr error
		want    string
	}{
		{"short_circuit_reused", Recorded{Record: recA, SameRequest: false, Auth: ReplayAuthAllowed()}, Unfenced(ta), nil, "KeyReused"},
		{"short_circuit_bind_err", Recorded{Record: recA, SameRequest: false, Auth: ReplayAuthAllowed()}, Unfenced(ta), bindErr, "Refuse"},
		{"same_request_proceeds", Recorded{Record: recA, SameRequest: true, Auth: ReplayAuthAllowed()}, Unfenced(ta), nil, "NeedProbe"},
		{"denied_proceeds", Recorded{Record: recA, SameRequest: false, Auth: ReplayAuthDenied(deniedErr)}, Unfenced(ta), nil, "NeedProbe"},
		{"different_token_proceeds", Recorded{Record: recA, SameRequest: false, Auth: ReplayAuthAllowed()}, Unfenced(tb), nil, "NeedProbe"},
		{"fenced_proceeds", Recorded{Record: recA, SameRequest: false, Auth: ReplayAuthAllowed()}, Fenced(ta.Sum(), ta), nil, "NeedProbe"},
		{"no_record_proceeds", NoRecord{}, Unfenced(ta), nil, "NeedProbe"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := BeforeFenceStep(tc.key, tc.fence, idempotency.RecordOfExecuteTx, tc.bindErr)
			switch tc.want {
			case "KeyReused":
				if kr, ok := got.(KeyReused); !ok || kr.Kind != idempotency.RecordOfExecuteTx {
					t.Fatalf("got %#v, want KeyReused", got)
				}
			case "Refuse":
				if r, ok := got.(Refuse); !ok || !errors.Is(r.Err, tc.bindErr) {
					t.Fatalf("got %#v, want Refuse{%v}", got, tc.bindErr)
				}
			case "NeedProbe":
				if _, ok := got.(NeedProbe); !ok {
					t.Fatalf("got %#v, want NeedProbe", got)
				}
			}
		})
	}
}

func TestFinishPrecedence(t *testing.T) {
	fenceErr := errors.New("fenced")
	bindErr := errors.New("bind")
	deniedErr := ErrRecordedReplayDenied()
	unauthErr := errors.New("unauth")
	rec := idempotency.Record{Kind: idempotency.RecordOfStartJob}

	if r, ok := Finish(Recorded{Record: rec, SameRequest: false, Auth: ReplayAuthDenied(deniedErr)}, fenceErr, idempotency.RecordOfStartJob, bindErr).(Refuse); !ok || !errors.Is(r.Err, fenceErr) {
		t.Fatalf("fence must beat bind and denied, got %#v", r)
	}
	if r, ok := Finish(Recorded{Record: rec, SameRequest: false, Auth: ReplayAuthDenied(deniedErr)}, nil, idempotency.RecordOfStartJob, bindErr).(Refuse); !ok || !errors.Is(r.Err, bindErr) {
		t.Fatalf("!SameRequest bind must beat denied, got %#v", r)
	}
	if r, ok := Finish(Recorded{Record: rec, SameRequest: true, Auth: ReplayAuthDenied(deniedErr)}, nil, idempotency.RecordOfStartJob, bindErr).(Refuse); !ok || !errors.Is(r.Err, deniedErr) {
		t.Fatalf("SameRequest denied must beat bind, got %#v", r)
	}
	if r, ok := Finish(Recorded{Record: rec, SameRequest: false, Auth: ReplayAuthUnauth(unauthErr)}, nil, idempotency.RecordOfStartJob, nil).(Refuse); !ok || !errors.Is(r.Err, unauthErr) {
		t.Fatalf("unauth must refuse before KeyReused, got %#v", r)
	}
	if kr, ok := Finish(Recorded{Record: rec, SameRequest: false, Auth: ReplayAuthAllowed()}, nil, idempotency.RecordOfStartJob, nil).(KeyReused); !ok || kr.Kind != idempotency.RecordOfStartJob {
		t.Fatalf("!SameRequest allowed must return KeyReused, got %#v", kr)
	}
	if _, ok := Finish(Recorded{Record: rec, SameRequest: true, Auth: ReplayAuthAllowed()}, nil, idempotency.RecordOfStartJob, nil).(Replay); !ok {
		t.Fatalf("SameRequest allowed must return Replay")
	}
	if r, ok := Finish(Expired{RawLen: 99}, nil, idempotency.RecordOfStartJob, bindErr).(Run); !ok || r.ReplacedBytes != 99 {
		t.Fatalf("Expired must return Run{99} ignoring bindErr, got %#v", r)
	}
	if r, ok := Finish(NoRecord{}, nil, idempotency.RecordOfStartJob, bindErr).(Run); !ok || r.ReplacedBytes != 0 {
		t.Fatalf("NoRecord must return Run{0} ignoring bindErr, got %#v", r)
	}
	if r, ok := Finish(nil, nil, idempotency.RecordOfStartJob, nil).(Refuse); !ok || r.Err == nil {
		t.Fatalf("nil KeyLookup must refuse")
	}
	if de, ok := errors.AsType[*dberr.Error](deniedErr); !ok || de.Reason() != reasons.PermissionDenied {
		t.Fatalf("ErrRecordedReplayDenied = %v, want PERMISSION_DENIED", deniedErr)
	}
}
