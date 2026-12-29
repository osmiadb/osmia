package sqlmodel_test

import (
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func eventSetting(name string, kind syntax.LiteralKind, raw string) *syntax.Setting {
	return &syntax.Setting{
		Name:  &syntax.Ident{Name: name},
		Value: &syntax.Literal{Kind: kind, Text: syntax.NewLiteralText(raw)},
	}
}

func TestApplyEventSettings(t *testing.T) {
	const (
		sec  = ids.DurationMicros(time.Second / time.Microsecond)
		mins = ids.DurationMicros(time.Minute / time.Microsecond)
		hour = ids.DurationMicros(time.Hour / time.Microsecond)
		ms   = ids.DurationMicros(time.Millisecond / time.Microsecond)
	)

	newSeededStream := func() sqlmodel.EventDef {
		s := catalog.NewStream(1)
		s.MaxSize = opt.Some[uint64](1 << 20)
		s.MaxSizePerTenant = opt.Some[uint64](1 << 20)
		s.MaxAge = opt.Some(5 * sec)
		return sqlmodel.EventDef{Stream: s}
	}
	newSeededQueue := func() sqlmodel.EventDef {
		return sqlmodel.EventDef{Queue: &catalog.Queue{
			ID:               2,
			MaxSize:          opt.Some[uint64](1 << 20),
			MaxSizePerTenant: opt.Some[uint64](1 << 20),
			DeliveryPolicy: catalog.DeliveryPolicy{
				DeadLetterMaxSize: opt.Some[uint64](1 << 20),
				CompletedMaxSize:  opt.Some[uint64](1 << 20),
				CompletedMaxAge:   opt.Some(5 * sec),
			},
		}}
	}

	for _, tc := range []struct {
		name      string
		base      func() sqlmodel.EventDef
		setting   *syntax.Setting
		errSubstr string
		check     func(t *testing.T, d sqlmodel.EventDef)
	}{
		{
			name:    "stream max_bytes size literal",
			base:    newSeededStream,
			setting: eventSetting("max_bytes", syntax.LiteralSize, "8MiB"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Stream.MaxSize, opt.Some[uint64](8<<20); got != want {
					t.Errorf("MaxSize = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "stream max_bytes_per_tenant size literal",
			base:    newSeededStream,
			setting: eventSetting("max_bytes_per_tenant", syntax.LiteralSize, "4MiB"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Stream.MaxSizePerTenant, opt.Some[uint64](4<<20); got != want {
					t.Errorf("MaxSizePerTenant = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "stream max_age interval literal",
			base:    newSeededStream,
			setting: eventSetting("max_age", syntax.LiteralInterval, "1h30m"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Stream.MaxAge, opt.Some(90*mins); got != want {
					t.Errorf("MaxAge = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "stream max_age NULL clears",
			base:    newSeededStream,
			setting: eventSetting("max_age", syntax.LiteralNull, ""),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if d.Stream.MaxAge.IsSome() {
					t.Errorf("MaxAge = %v, want none", d.Stream.MaxAge)
				}
			},
		},
		{
			name:    "stream max_bytes NULL clears",
			base:    newSeededStream,
			setting: eventSetting("max_bytes", syntax.LiteralNull, ""),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if d.Stream.MaxSize.IsSome() {
					t.Errorf("MaxSize = %v, want none", d.Stream.MaxSize)
				}
			},
		},
		{
			name:    "stream max_bytes_per_tenant NULL clears",
			base:    newSeededStream,
			setting: eventSetting("max_bytes_per_tenant", syntax.LiteralNull, ""),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if d.Stream.MaxSizePerTenant.IsSome() {
					t.Errorf("MaxSizePerTenant = %v, want none", d.Stream.MaxSizePerTenant)
				}
			},
		},
		{
			name:    "stream on_full DROP_OLDEST",
			base:    newSeededStream,
			setting: eventSetting("on_full", syntax.LiteralString, "DROP_OLDEST"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if d.Stream.OnFull != catalog.OnFullDropOldest {
					t.Errorf("OnFull = %v, want %v", d.Stream.OnFull, catalog.OnFullDropOldest)
				}
			},
		},
		{
			name:    "queue max_bytes size literal",
			base:    newSeededQueue,
			setting: eventSetting("max_bytes", syntax.LiteralSize, "16MiB"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Queue.MaxSize, opt.Some[uint64](16<<20); got != want {
					t.Errorf("MaxSize = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue max_bytes_per_tenant size literal",
			base:    newSeededQueue,
			setting: eventSetting("max_bytes_per_tenant", syntax.LiteralSize, "2MiB"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Queue.MaxSizePerTenant, opt.Some[uint64](2<<20); got != want {
					t.Errorf("MaxSizePerTenant = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue dead_letter_max_bytes size literal",
			base:    newSeededQueue,
			setting: eventSetting("dead_letter_max_bytes", syntax.LiteralSize, "4MiB"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Queue.DeadLetterMaxSize, opt.Some[uint64](4<<20); got != want {
					t.Errorf("DeadLetterMaxSize = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue completed_max_bytes size literal",
			base:    newSeededQueue,
			setting: eventSetting("completed_max_bytes", syntax.LiteralSize, "2MiB"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Queue.CompletedMaxSize, opt.Some[uint64](2<<20); got != want {
					t.Errorf("CompletedMaxSize = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue max_delivering integer literal",
			base:    newSeededQueue,
			setting: eventSetting("max_delivering", syntax.LiteralInt, "8"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Queue.MaxInflight, opt.Some[uint64](8); got != want {
					t.Errorf("MaxInflight = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue max_delivering_per_tenant integer literal",
			base:    newSeededQueue,
			setting: eventSetting("max_delivering_per_tenant", syntax.LiteralInt, "4"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Queue.MaxInflightPerTenant, opt.Some[uint64](4); got != want {
					t.Errorf("MaxInflightPerTenant = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue max_deliver integer literal",
			base:    newSeededQueue,
			setting: eventSetting("max_deliver", syntax.LiteralInt, "5"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Queue.MaxDeliver, uint64(5); got != want {
					t.Errorf("MaxDeliver = %d, want %d", got, want)
				}
			},
		},
		{
			name:    "queue ack_wait interval literal",
			base:    newSeededQueue,
			setting: eventSetting("ack_wait", syntax.LiteralInterval, "30s"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Queue.AckWait, 30*sec; got != want {
					t.Errorf("AckWait = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue retry_delay_min interval literal",
			base:    newSeededQueue,
			setting: eventSetting("retry_delay_min", syntax.LiteralInterval, "500ms"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Queue.RetryDelayMin, 500*ms; got != want {
					t.Errorf("RetryDelayMin = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue retry_delay_max interval literal",
			base:    newSeededQueue,
			setting: eventSetting("retry_delay_max", syntax.LiteralInterval, "1m"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Queue.RetryDelayMax, mins; got != want {
					t.Errorf("RetryDelayMax = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue completed_max_age interval literal",
			base:    newSeededQueue,
			setting: eventSetting("completed_max_age", syntax.LiteralInterval, "2h"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Queue.CompletedMaxAge, opt.Some(2*hour); got != want {
					t.Errorf("CompletedMaxAge = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue completed_max_age NULL clears",
			base:    newSeededQueue,
			setting: eventSetting("completed_max_age", syntax.LiteralNull, ""),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if d.Queue.CompletedMaxAge.IsSome() {
					t.Errorf("CompletedMaxAge = %v, want none", d.Queue.CompletedMaxAge)
				}
			},
		},
		{
			name:    "queue dead_letter_max_bytes NULL clears",
			base:    newSeededQueue,
			setting: eventSetting("dead_letter_max_bytes", syntax.LiteralNull, ""),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if d.Queue.DeadLetterMaxSize.IsSome() {
					t.Errorf("DeadLetterMaxSize = %v, want none", d.Queue.DeadLetterMaxSize)
				}
			},
		},
		{
			name:    "queue completed_max_bytes NULL clears",
			base:    newSeededQueue,
			setting: eventSetting("completed_max_bytes", syntax.LiteralNull, ""),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if d.Queue.CompletedMaxSize.IsSome() {
					t.Errorf("CompletedMaxSize = %v, want none", d.Queue.CompletedMaxSize)
				}
			},
		},
		{
			name:      "stream max_bytes rejects quoted string",
			base:      newSeededStream,
			setting:   eventSetting("max_bytes", syntax.LiteralString, "8 MiB"),
			errSubstr: "not a size literal",
		},
		{
			name:      "queue max_bytes rejects quoted string",
			base:      newSeededQueue,
			setting:   eventSetting("max_bytes", syntax.LiteralString, "8 MiB"),
			errSubstr: "not a size literal",
		},
		{
			name:      "queue dead_letter_max_bytes rejects quoted string",
			base:      newSeededQueue,
			setting:   eventSetting("dead_letter_max_bytes", syntax.LiteralString, "4 MiB"),
			errSubstr: "not a size literal",
		},
		{
			name:      "queue completed_max_bytes rejects quoted string",
			base:      newSeededQueue,
			setting:   eventSetting("completed_max_bytes", syntax.LiteralString, "2 MiB"),
			errSubstr: "not a size literal",
		},
		{
			name:      "queue max_delivering rejects size literal",
			base:      newSeededQueue,
			setting:   eventSetting("max_delivering", syntax.LiteralSize, "2B"),
			errSubstr: "not an integer literal",
		},
		{
			name:      "queue max_delivering rejects quoted string",
			base:      newSeededQueue,
			setting:   eventSetting("max_delivering", syntax.LiteralString, "2"),
			errSubstr: "not an integer literal",
		},
		{
			name:      "queue max_delivering_per_tenant rejects size literal",
			base:      newSeededQueue,
			setting:   eventSetting("max_delivering_per_tenant", syntax.LiteralSize, "2B"),
			errSubstr: "not an integer literal",
		},
		{
			name:      "stream max_age rejects size literal",
			base:      newSeededStream,
			setting:   eventSetting("max_age", syntax.LiteralSize, "2B"),
			errSubstr: "not an interval literal",
		},
		{
			name:      "queue ack_wait rejects size literal",
			base:      newSeededQueue,
			setting:   eventSetting("ack_wait", syntax.LiteralSize, "2B"),
			errSubstr: "not an interval literal",
		},
		{
			name:    "stream legacy max_size accepts quoted string",
			base:    newSeededStream,
			setting: eventSetting("max_size", syntax.LiteralString, "8 MiB"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Stream.MaxSize, opt.Some[uint64](8<<20); got != want {
					t.Errorf("MaxSize = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue legacy max_size accepts quoted string",
			base:    newSeededQueue,
			setting: eventSetting("max_size", syntax.LiteralString, "8 MiB"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Queue.MaxSize, opt.Some[uint64](8<<20); got != want {
					t.Errorf("MaxSize = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue legacy max_inflight accepts integer literal",
			base:    newSeededQueue,
			setting: eventSetting("max_inflight", syntax.LiteralInt, "4"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				if got, want := d.Queue.MaxInflight, opt.Some[uint64](4); got != want {
					t.Errorf("MaxInflight = %v, want %v", got, want)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := tc.base()
			err := sqlmodel.ApplyEventSettings(d, []*syntax.Setting{tc.setting})
			if tc.errSubstr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.errSubstr) {
					t.Fatalf("ApplyEventSettings(%s) err = %v, want containing %q", tc.setting.Name.Name, err, tc.errSubstr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ApplyEventSettings(%s): %v", tc.setting.Name.Name, err)
			}
			tc.check(t, d)
		})
	}
}

func TestParseSizeBytes(t *testing.T) {
	for _, tc := range []struct {
		raw       string
		want      uint64
		wantErr   error
		errSubstr string
	}{
		{raw: "1.5KiB", want: 1536},
		{raw: "0.5B", errSubstr: "fractional byte"},
		{raw: "16777216TiB", wantErr: strconv.ErrRange},
	} {
		t.Run(tc.raw, func(t *testing.T) {
			got, err := sqlmodel.ParseSizeBytes(tc.raw)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("ParseSizeBytes(%q) err = %v, want %v", tc.raw, err, tc.wantErr)
				}
				return
			}
			if tc.errSubstr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.errSubstr) {
					t.Fatalf("ParseSizeBytes(%q) err = %v, want containing %q", tc.raw, err, tc.errSubstr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseSizeBytes(%q): %v", tc.raw, err)
			}
			if got != tc.want {
				t.Errorf("ParseSizeBytes(%q) = %d, want %d", tc.raw, got, tc.want)
			}
		})
	}
}
