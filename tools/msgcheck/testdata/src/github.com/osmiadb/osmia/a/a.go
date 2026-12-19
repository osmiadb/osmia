package a

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"
	"unicode/utf8"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

const prefix = "table "

type size int64

func errorsOfTheServer(name string, n int, err error) { // want errorsOfTheServer:"p0:constMsg|safeArg|safeCause p1:safeArg|safeCause p2:safeCause"
	_ = dberr.New(1, "the table does not exist")
	_ = dberr.New(1, prefix+"does not exist")
	_ = dberr.New(1, fmt.Sprintf("the value has %d bytes, and the limit is %d", n, size(n)))
	_ = dberr.New(1, name)                                               // want `the message of an error or a log line is a constant`
	_ = dberr.New(1, err.Error())                                        // want `the message of an error or a log line is a constant`
	_ = dberr.New(1, prefix+name)                                        // want `the message of an error or a log line is a constant`
	_ = dberr.New(1, fmt.Sprintf("the table %s", name))                  // want `an argument of an error or a log line is a constant`
	_ = dberr.New(1, fmt.Sprintf(name))                                  // want `the message of an error or a log line is a constant`
	_ = dberr.New(1, fmt.Sprintf("%d %d", []any{n, n}...))               // want `an argument of an error or a log line is a constant`
	_ = dberr.New(1, "x", dberr.Field(2, "table"), dberr.Field(3, name)) // want `an argument of an error or a log line is a constant`
	//msgcheck:allow the name of a table is what errors may hold
	_ = dberr.New(1, "x", dberr.Field(3, name))
	_ = dberr.New(1, name) //msgcheck:allow the name of a table is what errors may hold
	_ = errors.New(name)
	e := dberr.New(1, "x")
	_ = e.Within(fmt.Sprintf("the step %d", n))
	_ = dberr.New(e.Reason(), "x")                  // want `dberr.New with the reason of another \*dberr.Error drops the metadata`
	_ = dberr.New((e.Reason()), "x")                // want `dberr.New with the reason of another \*dberr.Error drops the metadata`
	_ = e.Within(name)                              // want `the message of an error or a log line is a constant`
	_ = e.Within(fmt.Sprintf("the table %s", name)) // want `an argument of an error or a log line is a constant`
	_ = e.Within(name)                              //msgcheck:allow the name of a table is what errors may hold
}

func dataValues(ctx context.Context, l *logging.Logger, v types.Value, p *osmiav1.Value) { // want dataValues:"p2:safeCause p3:safeCause"
	_ = dberr.New(1, fmt.Sprintf("the value is NULL: %t, of the kind %d, with %d bytes, len %d, entries %d", v.IsNull(), v.Kind(), len(v.AsString()), v.Len(), v.Entries()))
	_ = dberr.New(1, fmt.Sprintf("the value %d", v.AsInt64()))             // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("the value %t", (v.AsBool())))            // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("the value %d", uint64(v.AsInt64())))     // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("the parameter %d", p.GetInt64Value()))   // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("the parameter %g", p.GetFloat64Value())) // want `is not the data of a value`
	l.Debug(ctx, "x", slog.Bool("value", p.GetBoolValue()))                // want `is not the data of a value`
	_ = events.DiskSpaceLow(uint64(v.AsInt64()), 1)                        // want `is not the data of a value`
	_ = dberr.New(1, "x", dberr.Field(2, v.AsString()))                    // want `is not the data of a value`
	//msgcheck:allow the test allows the data of a value
	_ = dberr.New(1, fmt.Sprintf("the value %d", v.AsInt64()))
}

type box struct {
	safe int64
	bad  int64
}

func localTaintFlows(ctx context.Context, l *logging.Logger, v types.Value, p *osmiav1.Value) { // want localTaintFlows:"p2:safeCause p3:safeCause"
	n := v.AsInt64()
	_ = dberr.New(1, fmt.Sprintf("bound %d", n)) // want `is not the data of a value`

	var m int64
	m = n + 1
	_ = dberr.New(1, fmt.Sprintf("derived %d", m)) // want `is not the data of a value`

	var acc int64 = 10
	acc += v.AsInt64()
	_ = dberr.New(1, fmt.Sprintf("compound %d", acc)) // want `is not the data of a value`

	_ = dberr.New(1, fmt.Sprintf("unary %d", -v.AsInt64()))              // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("bool %t", !v.AsBool()))                // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("cmp %t", v.AsInt64() == 42))           // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("min %d", min(v.AsInt64(), int64(10)))) // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("byte %d", v.AsString()[0]))            // want `is not the data of a value`

	s := v.AsString()
	_ = dberr.New(1, fmt.Sprintf("size %d runes %d", len(s), utf8.RuneCountInString(s)))
	for i, r := range s {
		_ = dberr.New(1, fmt.Sprintf("at offset %d", i))
		_ = dberr.New(1, fmt.Sprintf("rune %d", r)) // want `is not the data of a value`
	}
	for i, elem := range v.Elems() {
		_ = dberr.New(1, fmt.Sprintf("at elem %d", i))
		x := elem.AsInt64()
		_ = dberr.New(1, fmt.Sprintf("elem %d", x)) // want `is not the data of a value`
	}

	ptr := &n
	_ = dberr.New(1, fmt.Sprintf("deref %d", *ptr)) // want `is not the data of a value`

	b := box{safe: 7, bad: v.AsInt64()}
	_ = dberr.New(1, fmt.Sprintf("safe field %d", b.safe))
	_ = dberr.New(1, fmt.Sprintf("bad field %d", b.bad)) // want `is not the data of a value`
	b2 := b
	_ = dberr.New(1, fmt.Sprintf("copied safe %d", b2.safe))
	_ = dberr.New(1, fmt.Sprintf("copied bad %d", b2.bad)) // want `is not the data of a value`

	var b3 box
	b3.bad = v.AsInt64()
	_ = dberr.New(1, fmt.Sprintf("assigned safe %d", b3.safe))
	_ = dberr.New(1, fmt.Sprintf("assigned bad %d", b3.bad)) // want `is not the data of a value`

	// Lookup table indexed by tainted value leaks data.
	lut := map[bool]int{false: 0, true: 1}
	code := lut[v.AsBool()]
	_ = dberr.New(1, fmt.Sprintf("lut %d", code)) // want `is not the data of a value`

	// Closures: capture, parameter pass, and return value.
	fnCapture := func() {
		_ = dberr.New(1, fmt.Sprintf("captured %d", n)) // want `is not the data of a value`
	}
	fnCapture()

	fnParam := func(x int64) {
		_ = dberr.New(1, fmt.Sprintf("closure arg %d", x)) // want `is not the data of a value`
	}
	fnParam(v.AsInt64())

	func(x int64) {
		_ = dberr.New(1, fmt.Sprintf("iife %d", x)) // want `is not the data of a value`
	}(v.AsInt64())

	fnRet := func() int64 { return v.AsInt64() }
	got := fnRet()
	_ = dberr.New(1, fmt.Sprintf("closure ret %d", got)) // want `is not the data of a value`

	// Protobuf oneof type switch via GetKind().
	switch k := p.GetKind().(type) {
	case *osmiav1.Value_Int64Value:
		_ = dberr.New(1, fmt.Sprintf("oneof %d", k.Int64Value)) // want `is not the data of a value`
	case *osmiav1.Value_BoolValue:
		l.Debug(ctx, "x", slog.Bool("b", k.BoolValue)) // want `is not the data of a value`
	case *osmiav1.Value_TimestampValue:
		_ = dberr.New(1, fmt.Sprintf("ts %d", k.TimestampValue.GetSeconds())) // want `is not the data of a value`
	}

	// Internal cause logged in internal_error.
	_ = dberr.Internal(fmt.Errorf("defect at %d: %w", len(s), errors.New("x")))
	_ = dberr.Internal(fmt.Errorf("defect on %d", n)) // want `is not the data of a value`
}

func otherDataTypes(d decimal.Decimal, ts timeval.Timestamp, dt timeval.Date, iv timeval.Interval, lit *syntax.Literal, r streamkey.Receipt, sched commitrequest.Schedule, em *osmiav1.DeliveredMessage, st *osmiav1.ExtendRequest) { // want otherDataTypes:"p0:safeCause p1:safeCause p2:safeCause p3:safeCause"
	_ = dberr.New(1, fmt.Sprintf("scale %d digits %d at %d obj %d", d.Scale(), d.IntegerDigits(), lit.At, r.ObjectID))
	_ = dberr.New(1, fmt.Sprintf("sign %d", d.Sign())) // want `is not the data of a value`
	hi, lo, _ := d.Unscaled(2)
	_ = dberr.New(1, fmt.Sprintf("hi %d lo %d", hi, lo)) // want `is not the data of a value` `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("ts %d", ts.Micros()))  // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("dt %d", dt.Days()))    // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("iv %d", iv.Micros()))  // want `is not the data of a value`

	parsed, _ := strconv.ParseInt(lit.Text, 10, 64)
	_ = dberr.New(1, fmt.Sprintf("lit %d", parsed))            // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("token %d", r.Token))         // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("sched %d", sched.Token))     // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("payload %d", em.Payload[0])) // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("payload len %d", len(em.Payload)))
	_ = dberr.New(1, fmt.Sprintf("receipt %d", st.GetReceipt()[0])) // want `is not the data of a value`
}

func fenceTokens(q *osmiav1.QueryRequest, b *osmiav1.BeginTx, e *osmiav1.ExecuteTxRequest, sj *osmiav1.StartJobRequest, cj *osmiav1.ControlJobRequest) {
	_ = dberr.New(1, fmt.Sprintf("tag %d, token %d bytes", len(q.GetTag()), len(q.GetFenceToken())))
	_ = dberr.New(1, fmt.Sprintf("tag %d", q.GetTag()[0]))
	_ = dberr.New(1, fmt.Sprintf("token %d", q.GetFenceToken()[0]))  // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("token %d", q.FenceToken[0]))       // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("token %d", b.GetFenceToken()[0]))  // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("token %d", e.GetFenceToken()[0]))  // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("token %d", sj.GetFenceToken()[0])) // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("token %d", cj.FenceToken[0]))      // want `is not the data of a value`
}

func logLines(ctx context.Context, l *logging.Logger, name string, n uint64, d time.Duration, attrs []slog.Attr) { // want logLines:"p2:constMsg|safeArg p3:safeArg|safeCause p4:safeArg"
	l.Debug(ctx, "request ended", slog.Int("n", int(n)), slog.Duration("took", d), slog.Bool("ok", true), slog.String("kind", "read"))
	l.Debug(ctx, name)                           // want `the message of an error or a log line is a constant`
	l.Debug(ctx, "x", slog.String("name", name)) // want `an argument of an error or a log line is a constant`
	l.Debug(ctx, "x", slog.String(name, "v"))    // want `an attribute of a log line is a call of a function of log/slog with a constant key`
	l.Debug(ctx, "x", slog.Group("g"))           // want `an attribute of a log line is a call of a function of log/slog with a constant key`
	l.Debug(ctx, "x", attrs[0])                  // want `an attribute of a log line is a call of a function of log/slog with a constant key`
	l.Debug(ctx, "x", attrs...)                  // want `an attribute of a log line is a call of a function of log/slog with a constant key`
	logging.Other{}.Debug(ctx, name)
	_ = events.DiskSpaceLow(n, 10)
	_ = events.ServerStarted(dberr.Sprintf("v1"), dberr.Sprintf("%s", name), nil) // want `an argument of an error or a log line is a constant`
	_ = events.Name(name)
	_ = events.DiskSpaceLow(n, 1).Event()
}

func marks(name string) { // want marks:"p0:constMsg"
	// want +1 `needs the reason after it`
	//msgcheck:allow
	_ = dberr.New(1, name)

	//msgcheck:allow the comment is two lines above the place // want `allows nothing here`

	_ = dberr.New(1, name) // want `the message of an error or a log line is a constant`

	x := 1 //msgcheck:allow the comment is at the end of another line // want `allows nothing here`
	_ = x
}

func typedTexts(name string, n int64, u uint64, id dberr.Ident, m dberr.Msg, ms []dberr.Msg, f dberr.ConstMsg, v types.Value) { // want typedTexts:"p0:safeArg|safeCause p1:safeArg p2:safeArg p3:safeArg p4:safeArg p5:safeArg p6:constMsg p7:safeCause"
	_ = dberr.Sprintf("table %s has %d rows", id, n)
	_ = events.ServerStarted(m, dberr.Sprintf("%s", m), nil)
	_ = events.Audit(m, ms, &m)
	_ = dberr.New(1, "x", dberr.FieldIdent(2, id), dberr.FieldInt(3, n), dberr.FieldUint(4, u))
	_ = dberr.Sprintf(f)                                  // want `the message of an error or a log line is a constant`
	_ = dberr.Sprintf(dberr.ConstMsg(name))               // want `the message of an error or a log line is a constant`
	_ = dberr.Sprintf("table %s", name)                   // want `an argument of an error or a log line is a constant`
	_ = dberr.Sprintf("%d %d", []any{n, n}...)            // want `an argument of an error or a log line is a constant`
	_ = dberr.Sprintf("the value %d", v.AsInt64())        // want `is not the data of a value`
	_ = dberr.New(1, "x", dberr.FieldInt(3, v.AsInt64())) // want `is not the data of a value`
	//msgcheck:allow the name of a table is what logs may hold
	_ = events.ServerStarted(dberr.Sprintf("%s", name), m, nil)
}

func serverStartedAndFieldMsg(cfg config.Config, v types.Value, m dberr.Msg, name string) { // want serverStartedAndFieldMsg:"p1:safeCause p2:safeArg p3:safeArg|safeCause"
	_ = events.ServerStarted(m, m, cfg.Settings())
	badCfg := config.Config{Listen: v.AsString()}
	_ = events.ServerStarted(m, m, badCfg.Settings()) // want `an argument of an error or a log line is a constant`
	other := func() []slog.Attr { return nil }
	_ = events.ServerStarted(m, m, other()) // want `an argument of an error or a log line is a constant`
	_ = dberr.New(1, "x", dberr.FieldMsg(2, m))
	_ = dberr.New(1, "x", dberr.FieldMsg(2, dberr.Sprintf("ok")))
	_ = dberr.New(1, "x", dberr.FieldMsg(2, dberr.Sprintf("bad %s", name))) // want `an argument of an error or a log line is a constant`
}
