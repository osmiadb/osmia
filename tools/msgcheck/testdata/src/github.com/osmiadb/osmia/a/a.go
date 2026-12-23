package a

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/jose"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

const prefix = "table "

type size int64

var (
	pkgSecret string
	pkgConst  = dberr.ConstMsg(pkgSecret) // want `the message of an error or a log line is a constant`
	pkgErr    = dberr.New(1, pkgSecret)   // want `the message of an error or a log line is a constant`
	pkgFn     = func(s string) error {
		_ = dberr.New(1, s) // want `the message of an error or a log line is a constant`
		_, perr := strconv.Atoi(s)
		return perr // want `raw error from a quoting stdlib parser`
	}
)

func errorsOfTheServer(name string, n int, err error) {
	_ = dberr.New(1, "the table does not exist")
	_ = dberr.New(1, prefix+"does not exist")
	_ = dberr.New(1, fmt.Sprintf("the value has %d bytes, and the limit is %d", n, size(n)))
	_ = dberr.New(1, name)                                                               // want `the message of an error or a log line is a constant`
	_ = dberr.New(1, err.Error())                                                        // want `the message of an error or a log line is a constant`
	_ = dberr.New(1, prefix+name)                                                        // want `the message of an error or a log line is a constant`
	_ = dberr.New(1, fmt.Sprintf("the table %s", name))                                  // want `an argument of an error or a log line is a constant`
	_ = dberr.New(1, fmt.Sprintf(name))                                                  // want `the message of an error or a log line is a constant`
	_ = dberr.New(1, fmt.Sprintf("%d %d", []any{n, n}...))                               // want `an argument of an error or a log line is a constant`
	_ = dberr.New(1, "x", dberr.Field(2, "table"), dberr.Field(3, dberr.ConstMsg(name))) // want `the message of an error or a log line is a constant`
	//msgcheck:allow forbidden inside a business package // want `//msgcheck:allow is forbidden outside boundary files`
	_ = dberr.New(1, name) // want `the message of an error or a log line is a constant`
	_ = errors.New(name)
	e := dberr.New(1, "x")
	_ = e.Within(fmt.Sprintf("the step %d", n))
	_ = dberr.New(e.Reason(), "x")                  // want `dberr.New with the reason of another \*dberr.Error drops the metadata`
	_ = dberr.New((e.Reason()), "x")                // want `dberr.New with the reason of another \*dberr.Error drops the metadata`
	_ = e.Within(name)                              // want `the message of an error or a log line is a constant`
	_ = e.Within(fmt.Sprintf("the table %s", name)) // want `an argument of an error or a log line is a constant`
}

func dataValues(ctx context.Context, l *logging.Logger, v types.Value, p *osmiav1.Value) {
	_ = dberr.New(1, fmt.Sprintf("the value is NULL: %t, of the kind %d, with %d bytes, len %d, entries %d", v.IsNull(), v.Kind(), len(v.AsString()), v.Len(), v.Entries()))
	_ = dberr.New(1, fmt.Sprintf("the value %d", v.AsInt64()))                        // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("the value %t", (v.AsBool())))                       // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("the value %d", uint64(v.AsInt64())))                // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("the parameter %d", p.GetInt64Value()))              // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("the parameter %g", p.GetFloat64Value()))            // want `is not the data of a value`
	l.Debug(ctx, "x", slog.Bool("value", p.GetBoolValue()))                           // want `is not the data of a value`
	_ = events.DiskSpaceLow(uint64(v.AsInt64()), 1)                                   // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("fmt %s", strconv.FormatInt(v.AsInt64(), 10)))       // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("hex %s", hex.EncodeToString([]byte(v.AsString())))) // want `is not the data of a value`
}

type box struct {
	safe int64
	bad  int64
}

func (b box) GetBad() int64 { return b.bad }

type myErr struct {
	msg string
	err error
}

func (e *myErr) Error() string { return e.msg }

type strErr string

func (e strErr) Error() string { return string(e) }

type errHolder struct {
	safeErr error
	err     error
}

func localTaintFlows(ctx context.Context, l *logging.Logger, v types.Value, p *osmiav1.Value) {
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

	lut := map[bool]int{false: 0, true: 1}
	code := lut[v.AsBool()]
	_ = dberr.New(1, fmt.Sprintf("lut %d", code)) // want `is not the data of a value`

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

	switch k := p.GetKind().(type) {
	case *osmiav1.Value_Int64Value:
		_ = dberr.New(1, fmt.Sprintf("oneof %d", k.Int64Value)) // want `is not the data of a value`
	case *osmiav1.Value_BoolValue:
		l.Debug(ctx, "x", slog.Bool("b", k.BoolValue)) // want `is not the data of a value`
	case *osmiav1.Value_TimestampValue:
		_ = dberr.New(1, fmt.Sprintf("ts %d", k.TimestampValue.GetSeconds())) // want `is not the data of a value`
	}

	_ = dberr.Internal(fmt.Errorf("defect at %d: %w", len(s), errors.New("x")))
	_ = dberr.Internal(fmt.Errorf("defect on %d", n)) // want `is not the data of a value` `is not the data of a value`
}

func otherDataTypes(d decimal.Decimal, ts timeval.Timestamp, dt timeval.Date, iv timeval.Interval, lit *syntax.Literal, r streamkey.Receipt, sched commitrequest.Schedule, em *osmiav1.DeliveredMessage, st *osmiav1.ExtendRequest, sec config.Secret, fd fencetoken.Digest, td authz.TokenDigest, ev logentry.StreamEvent) error {
	_ = dberr.New(1, fmt.Sprintf("scale %d digits %d at %d obj %d lit %d tok %d ev %d", d.Scale(), d.IntegerDigits(), lit.At, r.ObjectID, lit.Text.Len(), ev.Payload.Len(), ev.Size()))
	_ = dberr.New(1, fmt.Sprintf("sign %d", d.Sign())) // want `is not the data of a value`
	hi, lo, _ := d.Unscaled(2)
	_ = dberr.New(1, fmt.Sprintf("hi %d lo %d", hi, lo)) // want `is not the data of a value` `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("ts %d", ts.Micros()))  // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("dt %d", dt.Days()))    // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("iv %d", iv.Micros()))  // want `is not the data of a value`

	parsed, perr := strconv.ParseInt(lit.Text.Raw(), 10, 64)
	_ = dberr.New(1, fmt.Sprintf("lit %d", parsed))            // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("token %d", r.Token.Raw()))   // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("sched %d", sched.Token))     // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("payload %d", em.Payload[0])) // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("payload len %d", len(em.Payload)))
	_ = dberr.New(1, fmt.Sprintf("receipt %d", st.GetReceipt()[0])) // want `is not the data of a value`

	_ = fmt.Errorf("lit %s", lit.Text.Raw()) // want `is not the data of a value`
	_ = fmt.Errorf("secret %s", sec.Value()) // want `is not the data of a value`
	_ = fmt.Errorf("digest %x", fd.Sum())    // want `is not the data of a value`
	var sd fencetoken.StaticDigest
	_ = fmt.Errorf("static digest %d", sd)       // want `is not the data of a value`
	_ = fmt.Errorf("static digest %x", sd.Sum()) // want `is not the data of a value`
	_ = fmt.Errorf("token digest %v", td)       // want `is not the data of a value`
	_ = fmt.Errorf("token digest %x", td.Sum()) // want `is not the data of a value`
	bs := fencetoken.NewBearerSecret("tok")
	_ = fmt.Errorf("bearer %s", bs.Raw()) // want `is not the data of a value`
	_ = fmt.Errorf("ev %s", ev.Name.Raw())   // want `is not the data of a value`
	_ = fmt.Errorf("tok %d", r.Token.Raw())  // want `is not the data of a value`
	_ = fmt.Errorf("parse: %w", perr)        // want `is not the data of a value`
	return perr                              // want `raw error from a quoting stdlib parser`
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

func logLines(ctx context.Context, l *logging.Logger, name string, n uint64, d time.Duration, attrs []slog.Attr) {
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

func typedTexts(name string, n int64, u uint64, id dberr.Ident, m dberr.Msg, ms []dberr.Msg, f dberr.ConstMsg, v types.Value) {
	_ = dberr.Sprintf("table %s has %d rows", id, n)
	_ = dberr.Const(f)
	_ = dberr.Sprintf(f)
	_ = events.ServerStarted(m, dberr.Sprintf("%s", m), nil)
	_ = events.Audit(m, ms, &m, nil, nil, m, nil, nil, nil, nil)
	_ = events.Audit(m, ms, &m, nil, nil, m, nil, nil, nil, &u)
	badU := uint64(v.AsInt64())
	_ = events.Audit(m, ms, &m, nil, nil, m, nil, nil, nil, &badU) // want `is not the data of a value`
	badPtr := &badU
	_ = events.Audit(m, ms, &m, nil, nil, m, nil, nil, nil, badPtr) // want `is not the data of a value`
	badFn := func() *uint64 { x := uint64(v.AsInt64()); return &x }
	_ = events.Audit(m, ms, &m, nil, nil, m, nil, nil, nil, badFn()) // want `is not the data of a value`
	type optCount struct{ c *uint64 }
	oc := optCount{c: &badU}
	_ = events.Audit(m, ms, &m, nil, nil, m, nil, nil, nil, oc.c) // want `is not the data of a value`
	_ = dberr.New(1, "x", dberr.FieldIdent(2, id), dberr.FieldInt(3, n), dberr.FieldUint(4, u))
	_ = dberr.Sprintf(dberr.ConstMsg(name))               // want `the message of an error or a log line is a constant`
	_ = dberr.Sprintf("table %s", name)                   // want `an argument of an error or a log line is a constant`
	_ = dberr.Sprintf("%d %d", []any{n, n}...)            // want `an argument of an error or a log line is a constant`
	_ = dberr.Sprintf("the value %d", v.AsInt64())        // want `is not the data of a value`
	_ = dberr.New(1, "x", dberr.FieldInt(3, v.AsInt64())) // want `is not the data of a value`
}

func serverStartedAndFieldMsg(cfg config.Config, v types.Value, m dberr.Msg, name string) {
	_ = events.ServerStarted(m, m, cfg.Settings())
	badCfg := config.Config{Listen: v.AsString()}
	_ = events.ServerStarted(m, m, badCfg.Settings()) // want `is not the data of a value`
	other := func() []slog.Attr { return nil }
	_ = events.ServerStarted(m, m, other()) // want `an argument of an error or a log line is a constant`
	_ = dberr.New(1, "x", dberr.FieldMsg(2, m))
	_ = dberr.New(1, "x", dberr.FieldMsg(2, dberr.Sprintf("ok")))
	_ = dberr.New(1, "x", dberr.FieldMsg(2, dberr.Sprintf("bad %s", name))) // want `an argument of an error or a log line is a constant`
}

func bypassRegressionChecks(ctx context.Context, v types.Value, sec config.Secret, ev logentry.StreamEvent, hdr http.Header, h *halt.Halter, raw string, bdata []byte) {
	// Method-value calls.
	getInt := v.AsInt64
	_ = dberr.New(1, fmt.Sprintf("mv %d", getInt())) // want `is not the data of a value`
	getSec := sec.Value
	_ = fmt.Errorf("sec %s", getSec()) // want `is not the data of a value`

	// Field-taint whole-struct, method receiver, pointer aliasing, and error-to-any.
	b := box{safe: 7, bad: v.AsInt64()}
	_ = dberr.New(1, fmt.Sprintf("safe %d", b.safe))
	_ = fmt.Errorf("box %+v", b)                        // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("boxm %d", b.GetBad())) // want `is not the data of a value`
	p := &b
	_ = dberr.New(1, fmt.Sprintf("ptr safe %d", p.safe))
	_ = dberr.New(1, fmt.Sprintf("ptr bad %d", p.bad)) // want `is not the data of a value`
	_, perr := strconv.ParseInt(raw, 10, 64)
	var a any = perr
	_ = fmt.Errorf("any %v", a) // want `is not the data of a value`

	// Indexed and dereferenced LHS writes.
	xs := make([]int64, 1)
	xs[0] = v.AsInt64()
	_ = dberr.New(1, fmt.Sprintf("xs %d", xs[0])) // want `is not the data of a value`
	mp := map[string]int64{}
	mp["k"] = v.AsInt64()
	_ = dberr.New(1, fmt.Sprintf("mp %d", mp["k"])) // want `is not the data of a value`
	var n int64
	ptr := &n
	*ptr = v.AsInt64()
	_ = dberr.New(1, fmt.Sprintf("deref lhs %d", *ptr)) // want `is not the data of a value`
	errs := make([]error, 1)
	badErr := errors.New(v.AsString()) // want `is not the data of a value`
	errs[0] = badErr
	_ = dberr.Internal(errs[0]) // want `is not the data of a value`

	// Custom errors and indirect tainted errors across cause sinks.
	var eh errHolder
	eh.err = badErr
	eh.safeErr = errors.New("safe")
	_ = dberr.Internal(eh.safeErr)
	_ = dberr.Internal(&myErr{msg: v.AsString()}) // want `is not the data of a value`
	_ = diskerr.Defect(eh.err)                    // want `is not the data of a value`
	_ = diskerr.Outside(errs[0])                  // want `is not the data of a value`
	_ = h.Stop(ctx, strErr(v.AsString()))         // want `is not the data of a value`
	errFn := func() error { return errors.New(v.AsString()) } // want `is not the data of a value`
	_ = halt.Record(errFn())                                  // want `is not the data of a value`
	_ = fmt.Errorf("wrap custom: %w", strErr(v.AsString()))   // want `is not the data of a value`
	_ = fmt.Errorf("wrap field: %w", eh.err)                  // want `is not the data of a value`
	_ = fmt.Errorf("wrap lit: %w", &myErr{msg: v.AsString()}) // want `is not the data of a value`

	// Closure def-use via var ValueSpec, naked return, and variadic params.
	var fnVal = func(x int64) {
		_ = dberr.New(1, fmt.Sprintf("var fn %d", x)) // want `is not the data of a value`
	}
	fnVal(v.AsInt64())
	var fnNaked = func() (out int64) {
		out = v.AsInt64()
		return
	}
	_ = dberr.New(1, fmt.Sprintf("naked fn %d", fnNaked())) // want `is not the data of a value`
	fnVar := func(fixed int64, rest ...int64) {
		_ = dberr.New(1, fmt.Sprintf("fixed %d", fixed))
		_ = dberr.New(1, fmt.Sprintf("rest %d", rest[0])) // want `is not the data of a value`
	}
	fnVar(1, 2, v.AsInt64())

	// StreamHeader.Name and net/http.Header.
	_ = fmt.Errorf("hdr name %s", ev.Headers[0].Name)          // want `is not the data of a value`
	_ = fmt.Errorf("hdr val %v", hdr.Values("Authorization"))  // want `is not the data of a value`
	_ = fmt.Errorf("hdr map %v", hdr["Authorization"])         // want `is not the data of a value`
	_ = fmt.Errorf("hdr get %s", hdr.Get("Authorization"))     // want `is not the data of a value`
	_ = bdata
}

func nakedQuotingReturn(raw string) (err error) {
	_, err = strconv.Atoi(raw)
	return // want `raw error from a quoting stdlib parser`
}

func nakedQuotingClosure(raw string) error {
	fn := func() (err error) {
		_, err = strconv.Atoi(raw)
		return // want `raw error from a quoting stdlib parser`
	}
	return fn() // want `raw error from a quoting stdlib parser`
}

func quotingPropagation(raw string) error {
	_, perr := strconv.Atoi(raw)
	var a any = perr
	return a.(error) // want `raw error from a quoting stdlib parser`
}

func quotingFieldAndIndex(raw string, pick bool) error {
	_, perr := strconv.Atoi(raw)
	var eh errHolder
	eh.err = perr
	if pick {
		return eh.err // want `raw error from a quoting stdlib parser`
	}
	errs := make([]error, 1)
	errs[0] = perr
	return errs[0] // want `raw error from a quoting stdlib parser`
}

func extraQuotingParsers(u *url.URL, raw string, data []byte, pick int) error {
	var tm time.Time
	var addr netip.Addr
	var ap netip.AddrPort
	var pfx netip.Prefix
	switch pick {
	case 0:
		_, err := u.Parse(raw)
		return err // want `raw error from a quoting stdlib parser`
	case 1:
		_, err := url.QueryUnescape(raw)
		return err // want `raw error from a quoting stdlib parser`
	case 2:
		_, err := url.PathUnescape(raw)
		return err // want `raw error from a quoting stdlib parser`
	case 3:
		return tm.UnmarshalText(data) // want `raw error from a quoting stdlib parser`
	case 4:
		return tm.UnmarshalJSON(data) // want `raw error from a quoting stdlib parser`
	case 5:
		return addr.UnmarshalText(data) // want `raw error from a quoting stdlib parser`
	case 6:
		return ap.UnmarshalText(data) // want `raw error from a quoting stdlib parser`
	default:
		return pfx.UnmarshalText(data) // want `raw error from a quoting stdlib parser`
	}
}

func forgeSyntaxIdent(raw string) dberr.Ident {
	return dberr.IdentOf(syntax.Ident{Name: raw}) // want `a value of a type that implements dberr.Named is made only in its own package`
}

func directMultiReturnQuoting(u *url.URL, raw string) (int, error) {
	fn := func(s string) (int, error) {
		return strconv.Atoi(s) // want `raw error from a quoting stdlib parser`
	}
	return fn(raw) // want `raw error from a quoting stdlib parser`
}

func directMultiReturnQuotingVariants(u *url.URL, raw string, pick int) {
	_ = func() (int, error) { return strconv.Atoi(raw) }                   // want `raw error from a quoting stdlib parser`
	_ = func() (*url.URL, error) { return u.Parse(raw) }                   // want `raw error from a quoting stdlib parser`
	_ = func() (string, error) { return url.QueryUnescape(raw) }           // want `raw error from a quoting stdlib parser`
	_ = func() (time.Time, error) { return time.Parse(time.RFC3339, raw) } // want `raw error from a quoting stdlib parser`
	_ = func() (netip.Addr, error) { return netip.ParseAddr(raw) }         // want `raw error from a quoting stdlib parser`
	_ = pick
}

func directMultiReturnAtoi(raw string) (int, error) {
	return strconv.Atoi(raw) // want `raw error from a quoting stdlib parser`
}

func directMultiReturnURLParse(u *url.URL, raw string) (*url.URL, error) {
	return u.Parse(raw) // want `raw error from a quoting stdlib parser`
}

func directMultiReturnQueryUnescape(raw string) (string, error) {
	return url.QueryUnescape(raw) // want `raw error from a quoting stdlib parser`
}

func directMultiReturnTimeParse(raw string) (time.Time, error) {
	return time.Parse(time.RFC3339, raw) // want `raw error from a quoting stdlib parser`
}

func directMultiReturnParseAddr(raw string) (netip.Addr, error) {
	return netip.ParseAddr(raw) // want `raw error from a quoting stdlib parser`
}

func indexedFieldAndFuncLitTaint(v types.Value) {
	bs := make([]box, 1)
	bs[0] = box{safe: 7, bad: v.AsInt64()}
	_ = dberr.New(1, fmt.Sprintf("bs safe %d", bs[0].safe))
	_ = fmt.Errorf("bs %+v", bs[0])                         // want `is not the data of a value`
	_ = dberr.New(1, fmt.Sprintf("bsm %d", bs[0].GetBad())) // want `is not the data of a value`

	b := box{safe: 7, bad: v.AsInt64()}
	fn := func(x box) {
		_ = dberr.New(1, fmt.Sprintf("fn safe %d", x.safe))
		_ = dberr.New(1, fmt.Sprintf("fn bad %d", x.bad)) // want `is not the data of a value`
		_ = fmt.Errorf("fn %+v", x)                       // want `is not the data of a value`
	}
	fn(b)

	fnRet := func() box { return b }
	_ = fmt.Errorf("fnret %+v", fnRet()) // want `is not the data of a value`

	fnRetNaked := func() (out box) {
		out = b
		return
	}
	_ = fmt.Errorf("fnretnaked %+v", fnRetNaked()) // want `is not the data of a value`
}

func bidirectionalPointerAlias(v types.Value, raw string) error {
	var s string
	ptr := &s
	*ptr = v.AsString()
	_ = fmt.Errorf("alias s %s", s) // want `is not the data of a value`

	var b box
	p := &b
	p.bad = v.AsInt64()
	_ = dberr.New(1, fmt.Sprintf("alias safe %d", b.safe))
	_ = fmt.Errorf("alias bad %d", b.bad) // want `is not the data of a value`

	var perr error
	ep := &perr
	_, *ep = strconv.Atoi(raw)
	return perr // want `raw error from a quoting stdlib parser`
}

func unverifiedJWTData(tok jose.UnverifiedJWT) {
	iss, _ := tok.Issuer()
	exp, _ := tok.Exp()
	_ = fmt.Errorf("jwt %v", tok) // want `is not the data of a value`
	_ = fmt.Errorf("iss %s", iss) // want `is not the data of a value`
	_ = fmt.Errorf("exp %v", exp) // want `is not the data of a value`
}
