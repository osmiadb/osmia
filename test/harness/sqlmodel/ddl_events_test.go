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
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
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
		ms   = ids.DurationMicros(time.Millisecond / time.Microsecond)
	)

	newSeededStream := func() (*catalog.Stream, sqlmodel.EventDef) {
		s := catalog.NewStream(1)
		s.MaxSize = opt.Some[uint64](1 << 20)
		s.MaxSizePerTenant = opt.Some[uint64](1 << 20)
		s.MaxAge = opt.Some(5 * sec)
		return s, sqlmodel.NewStreamEventDef(s)
	}
	newSeededQueue := func() (*catalog.Queue, sqlmodel.EventDef) {
		q := &catalog.Queue{
			ID:               2,
			MaxSize:          opt.Some[uint64](1 << 20),
			MaxSizePerTenant: opt.Some[uint64](1 << 20),
			DeliveryPolicy: catalog.DeliveryPolicy{
				DeadLetterMaxSize: opt.Some[uint64](1 << 20),
			},
		}
		return q, sqlmodel.NewQueueEventDef(q)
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
			base:    func() sqlmodel.EventDef { _, d := newSeededStream(); return d },
			setting: eventSetting("max_bytes", syntax.LiteralSize, "8MiB"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				s, _ := d.Match(sqlmodel.EventDefCases[*catalog.Stream]{
					Stream: func(s *catalog.Stream) *catalog.Stream { return s },
					Queue:  func(*catalog.Queue) *catalog.Stream { return nil },
					Event:  func(*catalog.Event) *catalog.Stream { return nil },
				})
				if got, want := s.MaxSize, opt.Some[uint64](8<<20); got != want {
					t.Errorf("MaxSize = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "stream max_bytes_per_tenant size literal",
			base:    func() sqlmodel.EventDef { _, d := newSeededStream(); return d },
			setting: eventSetting("max_bytes_per_tenant", syntax.LiteralSize, "4MiB"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				s, _ := d.Match(sqlmodel.EventDefCases[*catalog.Stream]{
					Stream: func(s *catalog.Stream) *catalog.Stream { return s },
					Queue:  func(*catalog.Queue) *catalog.Stream { return nil },
					Event:  func(*catalog.Event) *catalog.Stream { return nil },
				})
				if got, want := s.MaxSizePerTenant, opt.Some[uint64](4<<20); got != want {
					t.Errorf("MaxSizePerTenant = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "stream max_age interval literal",
			base:    func() sqlmodel.EventDef { _, d := newSeededStream(); return d },
			setting: eventSetting("max_age", syntax.LiteralInterval, "1h30m"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				s, _ := d.Match(sqlmodel.EventDefCases[*catalog.Stream]{
					Stream: func(s *catalog.Stream) *catalog.Stream { return s },
					Queue:  func(*catalog.Queue) *catalog.Stream { return nil },
					Event:  func(*catalog.Event) *catalog.Stream { return nil },
				})
				if got, want := s.MaxAge, opt.Some(90*mins); got != want {
					t.Errorf("MaxAge = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "stream max_age NULL clears",
			base:    func() sqlmodel.EventDef { _, d := newSeededStream(); return d },
			setting: eventSetting("max_age", syntax.LiteralNull, ""),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				s, _ := d.Match(sqlmodel.EventDefCases[*catalog.Stream]{
					Stream: func(s *catalog.Stream) *catalog.Stream { return s },
					Queue:  func(*catalog.Queue) *catalog.Stream { return nil },
					Event:  func(*catalog.Event) *catalog.Stream { return nil },
				})
				if s.MaxAge.IsSome() {
					t.Errorf("MaxAge = %v, want none", s.MaxAge)
				}
			},
		},
		{
			name:    "stream max_bytes NULL clears",
			base:    func() sqlmodel.EventDef { _, d := newSeededStream(); return d },
			setting: eventSetting("max_bytes", syntax.LiteralNull, ""),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				s, _ := d.Match(sqlmodel.EventDefCases[*catalog.Stream]{
					Stream: func(s *catalog.Stream) *catalog.Stream { return s },
					Queue:  func(*catalog.Queue) *catalog.Stream { return nil },
					Event:  func(*catalog.Event) *catalog.Stream { return nil },
				})
				if s.MaxSize.IsSome() {
					t.Errorf("MaxSize = %v, want none", s.MaxSize)
				}
			},
		},
		{
			name:    "stream max_bytes_per_tenant NULL clears",
			base:    func() sqlmodel.EventDef { _, d := newSeededStream(); return d },
			setting: eventSetting("max_bytes_per_tenant", syntax.LiteralNull, ""),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				s, _ := d.Match(sqlmodel.EventDefCases[*catalog.Stream]{
					Stream: func(s *catalog.Stream) *catalog.Stream { return s },
					Queue:  func(*catalog.Queue) *catalog.Stream { return nil },
					Event:  func(*catalog.Event) *catalog.Stream { return nil },
				})
				if s.MaxSizePerTenant.IsSome() {
					t.Errorf("MaxSizePerTenant = %v, want none", s.MaxSizePerTenant)
				}
			},
		},
		{
			name:    "stream on_full DROP_OLDEST",
			base:    func() sqlmodel.EventDef { _, d := newSeededStream(); return d },
			setting: eventSetting("on_full", syntax.LiteralString, "DROP_OLDEST"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				s, _ := d.Match(sqlmodel.EventDefCases[*catalog.Stream]{
					Stream: func(s *catalog.Stream) *catalog.Stream { return s },
					Queue:  func(*catalog.Queue) *catalog.Stream { return nil },
					Event:  func(*catalog.Event) *catalog.Stream { return nil },
				})
				if s.OnFull != catalog.OnFullDropOldest {
					t.Errorf("OnFull = %v, want %v", s.OnFull, catalog.OnFullDropOldest)
				}
			},
		},
		{
			name:    "queue max_bytes size literal",
			base:    func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting: eventSetting("max_bytes", syntax.LiteralSize, "16MiB"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				q, _ := d.Match(sqlmodel.EventDefCases[*catalog.Queue]{
					Stream: func(*catalog.Stream) *catalog.Queue { return nil },
					Queue:  func(q *catalog.Queue) *catalog.Queue { return q },
					Event:  func(*catalog.Event) *catalog.Queue { return nil },
				})
				if got, want := q.MaxSize, opt.Some[uint64](16<<20); got != want {
					t.Errorf("MaxSize = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue max_bytes_per_tenant size literal",
			base:    func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting: eventSetting("max_bytes_per_tenant", syntax.LiteralSize, "2MiB"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				q, _ := d.Match(sqlmodel.EventDefCases[*catalog.Queue]{
					Stream: func(*catalog.Stream) *catalog.Queue { return nil },
					Queue:  func(q *catalog.Queue) *catalog.Queue { return q },
					Event:  func(*catalog.Event) *catalog.Queue { return nil },
				})
				if got, want := q.MaxSizePerTenant, opt.Some[uint64](2<<20); got != want {
					t.Errorf("MaxSizePerTenant = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue dead_letter_max_bytes size literal",
			base:    func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting: eventSetting("dead_letter_max_bytes", syntax.LiteralSize, "4MiB"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				q, _ := d.Match(sqlmodel.EventDefCases[*catalog.Queue]{
					Stream: func(*catalog.Stream) *catalog.Queue { return nil },
					Queue:  func(q *catalog.Queue) *catalog.Queue { return q },
					Event:  func(*catalog.Event) *catalog.Queue { return nil },
				})
				if got, want := q.DeadLetterMaxSize, opt.Some[uint64](4<<20); got != want {
					t.Errorf("DeadLetterMaxSize = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue max_delivering integer literal",
			base:    func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting: eventSetting("max_delivering", syntax.LiteralInt, "8"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				q, _ := d.Match(sqlmodel.EventDefCases[*catalog.Queue]{
					Stream: func(*catalog.Stream) *catalog.Queue { return nil },
					Queue:  func(q *catalog.Queue) *catalog.Queue { return q },
					Event:  func(*catalog.Event) *catalog.Queue { return nil },
				})
				if got, want := q.MaxInflight, opt.Some[uint64](8); got != want {
					t.Errorf("MaxInflight = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue max_delivering_per_tenant integer literal",
			base:    func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting: eventSetting("max_delivering_per_tenant", syntax.LiteralInt, "4"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				q, _ := d.Match(sqlmodel.EventDefCases[*catalog.Queue]{
					Stream: func(*catalog.Stream) *catalog.Queue { return nil },
					Queue:  func(q *catalog.Queue) *catalog.Queue { return q },
					Event:  func(*catalog.Event) *catalog.Queue { return nil },
				})
				if got, want := q.MaxInflightPerTenant, opt.Some[uint64](4); got != want {
					t.Errorf("MaxInflightPerTenant = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue max_deliver integer literal",
			base:    func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting: eventSetting("max_deliver", syntax.LiteralInt, "5"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				q, _ := d.Match(sqlmodel.EventDefCases[*catalog.Queue]{
					Stream: func(*catalog.Stream) *catalog.Queue { return nil },
					Queue:  func(q *catalog.Queue) *catalog.Queue { return q },
					Event:  func(*catalog.Event) *catalog.Queue { return nil },
				})
				if got, want := q.MaxDeliver, uint64(5); got != want {
					t.Errorf("MaxDeliver = %d, want %d", got, want)
				}
			},
		},
		{
			name:    "queue ack_wait interval literal",
			base:    func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting: eventSetting("ack_wait", syntax.LiteralInterval, "30s"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				q, _ := d.Match(sqlmodel.EventDefCases[*catalog.Queue]{
					Stream: func(*catalog.Stream) *catalog.Queue { return nil },
					Queue:  func(q *catalog.Queue) *catalog.Queue { return q },
					Event:  func(*catalog.Event) *catalog.Queue { return nil },
				})
				if got, want := q.AckWait, 30*sec; got != want {
					t.Errorf("AckWait = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue retry_delay_min interval literal",
			base:    func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting: eventSetting("retry_delay_min", syntax.LiteralInterval, "500ms"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				q, _ := d.Match(sqlmodel.EventDefCases[*catalog.Queue]{
					Stream: func(*catalog.Stream) *catalog.Queue { return nil },
					Queue:  func(q *catalog.Queue) *catalog.Queue { return q },
					Event:  func(*catalog.Event) *catalog.Queue { return nil },
				})
				if got, want := q.RetryDelayMin, 500*ms; got != want {
					t.Errorf("RetryDelayMin = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue retry_delay_max interval literal",
			base:    func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting: eventSetting("retry_delay_max", syntax.LiteralInterval, "1m"),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				q, _ := d.Match(sqlmodel.EventDefCases[*catalog.Queue]{
					Stream: func(*catalog.Stream) *catalog.Queue { return nil },
					Queue:  func(q *catalog.Queue) *catalog.Queue { return q },
					Event:  func(*catalog.Event) *catalog.Queue { return nil },
				})
				if got, want := q.RetryDelayMax, mins; got != want {
					t.Errorf("RetryDelayMax = %v, want %v", got, want)
				}
			},
		},
		{
			name:    "queue dead_letter_max_bytes NULL clears",
			base:    func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting: eventSetting("dead_letter_max_bytes", syntax.LiteralNull, ""),
			check: func(t *testing.T, d sqlmodel.EventDef) {
				q, _ := d.Match(sqlmodel.EventDefCases[*catalog.Queue]{
					Stream: func(*catalog.Stream) *catalog.Queue { return nil },
					Queue:  func(q *catalog.Queue) *catalog.Queue { return q },
					Event:  func(*catalog.Event) *catalog.Queue { return nil },
				})
				if q.DeadLetterMaxSize.IsSome() {
					t.Errorf("DeadLetterMaxSize = %v, want none", q.DeadLetterMaxSize)
				}
			},
		},
		{
			name:      "stream max_bytes rejects quoted string",
			base:      func() sqlmodel.EventDef { _, d := newSeededStream(); return d },
			setting:   eventSetting("max_bytes", syntax.LiteralString, "8 MiB"),
			errSubstr: "not a size literal",
		},
		{
			name:      "queue max_bytes rejects quoted string",
			base:      func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting:   eventSetting("max_bytes", syntax.LiteralString, "8 MiB"),
			errSubstr: "not a size literal",
		},
		{
			name:      "queue dead_letter_max_bytes rejects quoted string",
			base:      func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting:   eventSetting("dead_letter_max_bytes", syntax.LiteralString, "4 MiB"),
			errSubstr: "not a size literal",
		},
		{
			name:      "queue max_delivering rejects size literal",
			base:      func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting:   eventSetting("max_delivering", syntax.LiteralSize, "2B"),
			errSubstr: "not an integer literal",
		},
		{
			name:      "queue max_delivering rejects quoted string",
			base:      func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting:   eventSetting("max_delivering", syntax.LiteralString, "2"),
			errSubstr: "not an integer literal",
		},
		{
			name:      "queue max_delivering_per_tenant rejects size literal",
			base:      func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting:   eventSetting("max_delivering_per_tenant", syntax.LiteralSize, "2B"),
			errSubstr: "not an integer literal",
		},
		{
			name:      "stream max_age rejects size literal",
			base:      func() sqlmodel.EventDef { _, d := newSeededStream(); return d },
			setting:   eventSetting("max_age", syntax.LiteralSize, "2B"),
			errSubstr: "not an interval literal",
		},
		{
			name:      "queue ack_wait rejects size literal",
			base:      func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting:   eventSetting("ack_wait", syntax.LiteralSize, "2B"),
			errSubstr: "not an interval literal",
		},
		{
			name:      "queue ack_wait rejects string literal",
			base:      func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting:   eventSetting("ack_wait", syntax.LiteralString, "10 seconds"),
			errSubstr: "not an interval literal",
		},
		{
			name:      "stream rejects unknown max_size setting",
			base:      func() sqlmodel.EventDef { _, d := newSeededStream(); return d },
			setting:   eventSetting("max_size", syntax.LiteralSize, "8MiB"),
			errSubstr: "max_size",
		},
		{
			name:      "queue rejects unknown max_inflight setting",
			base:      func() sqlmodel.EventDef { _, d := newSeededQueue(); return d },
			setting:   eventSetting("max_inflight", syntax.LiteralInt, "4"),
			errSubstr: "max_inflight",
		},
		{
			name:      "zero EventDef returns error",
			base:      func() sqlmodel.EventDef { return sqlmodel.EventDef{} },
			setting:   eventSetting("max_bytes", syntax.LiteralSize, "8MiB"),
			errSubstr: "event definition is missing",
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

func TestSameCreatedEventsForCreateEventAndZeroDef(t *testing.T) {
	zero := sqlmodel.EventDef{}
	if zero.Valid() || zero.Kind() != 0 || zero.ID() != 0 {
		t.Fatalf("zero EventDef = (valid=%v, kind=%v, id=%v), want (false, 0, 0)", zero.Valid(), zero.Kind(), zero.ID())
	}
	p, err := syntax.Parse("CREATE EVENT el_t (type STRING, payload BYTES) SET max_bytes = 2MiB")
	if err != nil {
		t.Fatal(err)
	}
	ev := catalog.NewEvent(10)
	ev.Columns = []catalog.Column{
		{ID: 1, Name: "type", Type: types.Of(types.String)},
		{ID: 2, Name: "payload", Type: types.Of(types.Bytes)},
	}
	ev.MaxColumnID = 2
	ev.MaxSize = opt.Some[uint64](2 << 20)
	if err := sqlmodel.SameCreatedEvents(p.Statement, sqlmodel.NewEventLogEventDef(ev)); err != nil {
		t.Fatalf("SameCreatedEvents(matching) = %v, want nil", err)
	}
	wrong := ev.Clone()
	wrong.MaxSize = opt.Some[uint64](4 << 20)
	if err := sqlmodel.SameCreatedEvents(p.Statement, sqlmodel.NewEventLogEventDef(wrong)); err == nil || !strings.Contains(err.Error(), "settings") {
		t.Fatalf("SameCreatedEvents(wrong settings) = %v, want settings error", err)
	}
	wrongCols := ev.Clone()
	wrongCols.Columns = wrongCols.Columns[:1]
	if err := sqlmodel.SameCreatedEvents(p.Statement, sqlmodel.NewEventLogEventDef(wrongCols)); err == nil || !strings.Contains(err.Error(), "columns") {
		t.Fatalf("SameCreatedEvents(wrong cols) = %v, want columns error", err)
	}
}

func TestEmitQueryBindUnparseAndRowInputs(t *testing.T) {
	cat := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	src := catalog.NewTable(1)
	if _, err := src.AddColumn("k", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := src.AddColumn("t", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if _, err := src.AddColumn("p", types.Of(types.Bytes)); err != nil {
		t.Fatal(err)
	}
	if err := src.SetPrimaryKey("src_pk", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if err := cat.PutTable("src", src); err != nil {
		t.Fatal(err)
	}
	ev := catalog.NewEvent(2)
	ev.Columns = []catalog.Column{
		{ID: 1, Name: "type", Type: types.Of(types.String)},
		{ID: 2, Name: "payload", Type: types.Of(types.Bytes)},
	}
	ev.MaxColumnID = 2
	if err := cat.PutEvents("el_t", sqlmodel.EventTable(ev.ID, sqlmodel.EventLogSchema(ev))); err != nil {
		t.Fatal(err)
	}
	p, perr := syntax.Parse("EMIT INTO el_t (type, payload) SELECT t, p FROM src")
	if perr != nil {
		t.Fatal(perr)
	}
	b, berr := sqlmodel.Bind(cat, p.Statement, nil)
	if berr != nil {
		t.Fatalf("Bind(EMIT ... SELECT): %v", berr)
	}
	text, uerr := sqlmodel.Unparse(b, cat)
	if uerr != nil {
		t.Fatalf("Unparse(EMIT ... SELECT): %v", uerr)
	}
	if !strings.Contains(text, "SELECT") {
		t.Fatalf("Unparse(EMIT ... SELECT) = %q, want query text containing SELECT", text)
	}
	em := p.Statement.(*syntax.Emit)
	if n, ok := sqlmodel.RowInputs(em, nil); ok || n != 0 {
		t.Fatalf("RowInputs(EMIT ... SELECT) = (%d, %v), want (0, false)", n, ok)
	}
	synthetic := &syntax.Emit{
		Query:  em.Query,
		Values: [][]syntax.Expr{{&syntax.Literal{Kind: syntax.LiteralInt, Text: syntax.NewLiteralText("1")}}},
	}
	if n, ok := sqlmodel.RowInputs(synthetic, nil); ok || n != 0 {
		t.Fatalf("RowInputs(synthetic Query+Values) = (%d, %v), want (0, false)", n, ok)
	}
}

func TestDDLBatchAlterAndDropEventLog(t *testing.T) {
	ev := catalog.NewEvent(77)
	ev.Columns = []catalog.Column{
		{ID: 1, Name: "type", Type: types.Of(types.String)},
		{ID: 2, Name: "payload", Type: types.Of(types.Bytes)},
	}
	ev.MaxColumnID = 2
	names := map[string]catalog.ObjectID{"el_tmp": 77}
	lookupDef := func(name string) (catalog.ObjectID, *catalog.Event, bool) {
		id, ok := names[name]
		if !ok {
			return 0, nil, false
		}
		return id, ev, true
	}
	lookupID := func(name string) (catalog.ObjectID, bool) {
		id, ok := names[name]
		return id, ok
	}
	b := sqlmodel.NewDDLBatch(sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout()))
	pRen, perr := syntax.Parse("ALTER EVENT el_tmp RENAME TO el_new")
	if perr != nil {
		t.Fatal(perr)
	}
	oldN, newN, renamed, err := b.AlterEventLog(pRen.Statement.(*syntax.AlterEvent), lookupDef, func(catalog.Column) (sqlmodel.Value, error) { return history.NullValue(), nil }, nil)
	if err != nil || !renamed || oldN != "el_tmp" || newN != "el_new" {
		t.Fatalf("AlterEventLog rename = (%q, %q, %v, %v), want (el_tmp, el_new, true, nil)", oldN, newN, renamed, err)
	}
	gotRen := b.RenamedEventLogs()
	if v, ok := gotRen["el_tmp"]; !ok || v.IsSome() {
		t.Fatalf("RenamedEventLogs[el_tmp] = (%v, %v), want (none, true)", v, ok)
	}
	if v, ok := gotRen["el_new"]; !ok || v != opt.Some[catalog.ObjectID](77) {
		t.Fatalf("RenamedEventLogs[el_new] = (%v, %v), want (Some(77), true)", v, ok)
	}
	pDrop, perr := syntax.Parse("DROP EVENT el_new")
	if perr != nil {
		t.Fatal(perr)
	}
	dropID, skip, err := b.DropEventLog(pDrop.Statement.(*syntax.DropEvent), func(name string) (catalog.ObjectID, bool) {
		if target, ok := b.RenamedEventLogs()[name]; ok {
			return target.Get()
		}
		return lookupID(name)
	})
	if err != nil || skip || dropID != 77 {
		t.Fatalf("DropEventLog = (%d, %v, %v), want (77, false, nil)", dropID, skip, err)
	}
	if _, stillAltered := b.AlteredEventLogs()[77]; stillAltered {
		t.Fatalf("AlteredEventLogs still contains dropped event 77: %+v", b.AlteredEventLogs())
	}
	if v, ok := b.RenamedEventLogs()["el_new"]; ok {
		t.Fatalf("RenamedEventLogs still contains dropped name el_new: %v", v)
	}
	if v, ok := b.RenamedEventLogs()["el_tmp"]; !ok || v.IsSome() {
		t.Fatalf("RenamedEventLogs[el_tmp] after drop = (%v, %v), want (none, true)", v, ok)
	}

	t.Run("DROP a then RENAME b TO a clears droppedEventLogs", func(t *testing.T) {
		evA := catalog.NewEvent(101)
		evA.Columns = []catalog.Column{{ID: 1, Name: "type", Type: types.Of(types.String)}, {ID: 2, Name: "payload", Type: types.Of(types.Bytes)}}
		evA.MaxColumnID = 2
		evB := catalog.NewEvent(102)
		evB.Columns = []catalog.Column{{ID: 1, Name: "type", Type: types.Of(types.String)}, {ID: 2, Name: "payload", Type: types.Of(types.Bytes)}}
		evB.MaxColumnID = 2
		baseNames := map[string]catalog.ObjectID{"el_a": 101, "el_b": 102}
		baseDefs := map[catalog.ObjectID]*catalog.Event{101: evA, 102: evB}
		batch := sqlmodel.NewDDLBatch(sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout()))
		lookup := func(name string) (catalog.ObjectID, *catalog.Event, bool) {
			if batch.EventLogDropped(name) {
				return 0, nil, false
			}
			if target, ok := batch.RenamedEventLogs()[name]; ok {
				id, ok := target.Get()
				if !ok {
					return 0, nil, false
				}
				return id, baseDefs[id], baseDefs[id] != nil
			}
			id, ok := baseNames[name]
			return id, baseDefs[id], ok && baseDefs[id] != nil
		}
		lookupIDOnly := func(name string) (catalog.ObjectID, bool) {
			id, _, ok := lookup(name)
			return id, ok
		}
		parse := func(q string) syntax.Statement {
			t.Helper()
			p, err := syntax.Parse(q)
			if err != nil {
				t.Fatal(err)
			}
			return p.Statement
		}
		if id, skip, err := batch.DropEventLog(parse("DROP EVENT el_a").(*syntax.DropEvent), lookupIDOnly); err != nil || skip || id != 101 {
			t.Fatalf("DROP el_a = (%d, %v, %v), want (101, false, nil)", id, skip, err)
		}
		if !batch.EventLogDropped("el_a") {
			t.Fatal("EventLogDropped(el_a) = false after DROP")
		}
		if _, _, renamed, err := batch.AlterEventLog(parse("ALTER EVENT el_b RENAME TO el_a").(*syntax.AlterEvent), lookup, func(catalog.Column) (sqlmodel.Value, error) { return history.NullValue(), nil }, nil); err != nil || !renamed {
			t.Fatalf("RENAME el_b TO el_a = (%v, %v), want (true, nil)", renamed, err)
		}
		if batch.EventLogDropped("el_a") {
			t.Fatal("EventLogDropped(el_a) = true after RENAME el_b TO el_a")
		}
		if _, _, _, err := batch.AlterEventLog(parse("ALTER EVENT el_a SET max_bytes = 2MiB").(*syntax.AlterEvent), lookup, func(catalog.Column) (sqlmodel.Value, error) { return history.NullValue(), nil }, nil); err != nil {
			t.Fatalf("ALTER el_a SET max_bytes: %v", err)
		}
		altB := batch.AlteredEventLogs()[102]
		if altB == nil {
			t.Fatalf("AlteredEventLogs missing renamed event 102: %+v", batch.AlteredEventLogs())
		}
		sz, _ := altB.Settings.Limits()
		if sz != 2<<20 {
			t.Fatalf("renamed event 102 max_bytes = %d, want %d", sz, 2<<20)
		}
		if id, skip, err := batch.DropEventLog(parse("DROP EVENT el_a").(*syntax.DropEvent), lookupIDOnly); err != nil || skip || id != 102 {
			t.Fatalf("second DROP el_a = (%d, %v, %v), want (102, false, nil)", id, skip, err)
		}
	})
}
