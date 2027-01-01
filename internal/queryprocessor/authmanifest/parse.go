// Package authmanifest parses, statically validates, resolves, and diffs
// declarative auth.toml manifests for static tokens and external JWT issuers.
//
// # Invariants
//
//   - SecretText stores literal and resolved field texts inside a
//     unique.Handle[string] with String and GoString returning "[redacted]",
//     so raw bytes do not leak even when formatted inside Manifest, opt.Val,
//     or other enclosing structs. msgcheck taints SecretText and any text
//     extracted through Raw.
//   - EnvVarName implements dberr.Named and is constructed solely by
//     ParseEnvVarName enforcing ^[A-Z_][A-Z0-9_]*$. Missing or empty
//     environment diagnostics report only EnvVarName.
//   - Parse never wraps or forwards raw TOML parser error messages, highlights,
//     or unknown key names; it reports only 1-based (Line, Column) positions
//     and known schema key names.
//   - Parse enforces strict TOML v1.0.0 inline tables (no newlines, comments,
//     or trailing commas) and rejects TOML v1.1.0-only basic string escapes
//     (\e and \x). It performs zero "${VAR}" interpolation.
//   - Every Diagnostic carries a dberr.Msg and only a validated Object name
//     (opt.Val[types.ValidName]) so unvalidated input text cannot reach errors
//     or stdout/stderr.
//   - PlanSync excludes the reserved "admin" token from managed tokens while
//     keeping its digest in the forbidden set for parking ALTER selection.
//     It emits DROP before ALTER before CREATE, breaking sha256 and
//     same-issuer (audience, subject) swap cycles with deterministic two-step
//     parking ALTER statements that preserve ObjectID, last_used_at, and
//     unchanged-jwks_url JWKS caches.
package authmanifest

import (
	"bytes"
	"errors"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
	"unique"

	"github.com/pelletier/go-toml/v2/unstable"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// MaxManifestBytes is the maximum permitted size of one auth.toml file.
const MaxManifestBytes = 16 << 20

// MaxTokenIssuers is the maximum number of [[token_issuer]] entries permitted
// in one auth.toml manifest.
const MaxTokenIssuers = 64

const redacted = "[redacted]"

// SecretText holds a literal or resolved auth.toml field text inside a
// unique.Handle[string] so fmt verbs cannot print its raw bytes even when
// nested inside enclosing structs or opt.Val.
type SecretText struct {
	h unique.Handle[string]
}

// NewSecretText wraps s as a SecretText.
func NewSecretText(s string) SecretText {
	return SecretText{h: unique.Make(s)}
}

// Raw returns the underlying text. msgcheck taints callers of Raw because its
// receiver SecretText is a tainted data type.
func (s SecretText) Raw() string {
	if s.IsZero() {
		return ""
	}
	return s.h.Value()
}

// IsZero reports whether s is the zero SecretText.
func (s SecretText) IsZero() bool { return s.h == (unique.Handle[string]{}) }

// String returns a fixed redacted marker, never the underlying bytes.
func (SecretText) String() string { return redacted }

// GoString returns a fixed redacted marker, never the underlying bytes.
func (SecretText) GoString() string { return redacted }

// EnvVarName is a validated environment variable name matching
// ^[A-Z_][A-Z0-9_]*$. It implements dberr.Named.
type EnvVarName struct {
	s string
}

// ParseEnvVarName validates s against ^[A-Z_][A-Z0-9_]*$. The returned error
// never quotes s.
func ParseEnvVarName(s string) (EnvVarName, error) {
	if !isValidEnvVarName(s) {
		return EnvVarName{}, dberr.New(reasons.InvalidValue, "environment variable name must match ^[A-Z_][A-Z0-9_]*$")
	}
	return EnvVarName{s: s}, nil
}

func isValidEnvVarName(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if ('A' <= c && c <= 'Z') || c == '_' || ('0' <= c && c <= '9' && i > 0) {
			continue
		}
		return false
	}
	return true
}

// String returns the validated environment variable name.
func (e EnvVarName) String() string { return e.s }

// IdentName returns the validated environment variable name for errors and logs.
func (e EnvVarName) IdentName() string { return e.s }

// IsZero reports whether e is the zero EnvVarName.
func (e EnvVarName) IsZero() bool { return e.s == "" }

// ValueOrEnv is a sealed union of a literal SecretText or an EnvVarName
// reference written as { env = "<VAR>" }.
type ValueOrEnv struct {
	impl valueOrEnvKind
}

//sumtype:decl
type valueOrEnvKind interface {
	acceptValueOrEnv(valueOrEnvVisitor)
}

type valueOrEnvVisitor interface {
	literal(SecretText)
	envRef(EnvVarName)
}

type literalValue struct{ text SecretText }
type envRefValue struct{ name EnvVarName }

func (v literalValue) acceptValueOrEnv(vis valueOrEnvVisitor) { vis.literal(v.text) }
func (v envRefValue) acceptValueOrEnv(vis valueOrEnvVisitor)  { vis.envRef(v.name) }

// ValueOrEnvCases handles every ValueOrEnv variant.
//
//exhaustruct:enforce
type ValueOrEnvCases[R any] struct {
	Literal func(SecretText) R
	EnvRef  func(EnvVarName) R
}

type valueOrEnvMatcher[R any] struct {
	cases ValueOrEnvCases[R]
	out   R
}

func (m *valueOrEnvMatcher[R]) literal(t SecretText) { m.out = m.cases.Literal(t) }
func (m *valueOrEnvMatcher[R]) envRef(v EnvVarName)  { m.out = m.cases.EnvRef(v) }

// Literal constructs a literal ValueOrEnv holding t.
func Literal(t SecretText) ValueOrEnv { return ValueOrEnv{impl: literalValue{text: t}} }

// EnvRef constructs an environment-variable reference ValueOrEnv holding name.
func EnvRef(name EnvVarName) ValueOrEnv { return ValueOrEnv{impl: envRefValue{name: name}} }

// Valid reports whether v holds either a Literal or an EnvRef.
func (v ValueOrEnv) Valid() bool { return v.impl != nil }

// Match dispatches exhaustively over v. Calling Match on a zero ValueOrEnv panics.
func (v ValueOrEnv) Match[R any](cases ValueOrEnvCases[R]) R {
	m := &valueOrEnvMatcher[R]{cases: cases}
	v.impl.acceptValueOrEnv(m)
	return m.out
}

// Span is a 1-based source line and column inside an auth.toml file.
type Span struct {
	Line   int
	Column int
}

// EntryKind identifies the auth.toml entry targeted by a Diagnostic.
type EntryKind uint8

const (
	// EntryFile targets the manifest file as a whole.
	EntryFile EntryKind = iota
	// EntryToken targets one [[token]] entry.
	EntryToken
	// EntryTokenIssuer targets one [[token_issuer]] entry.
	EntryTokenIssuer
)

// String returns "", "token", or "token_issuer".
func (k EntryKind) String() string {
	switch k {
	case EntryFile:
		return ""
	case EntryToken:
		return "token"
	case EntryTokenIssuer:
		return "token_issuer"
	default:
		return ""
	}
}

// Diagnostic describes one parse, static validation, or resolution failure
// without exposing any secret or unvalidated input bytes.
type Diagnostic struct {
	Span    Span
	Kind    EntryKind
	Name    opt.Val[types.ValidName]
	Reason  reasons.Error
	Message dberr.Msg
}

// StringField holds a literal-only TOML string value and its source span.
type StringField struct {
	Value SecretText
	Span  Span
}

// ValueOrEnvField holds a ValueOrEnv field and its source span.
type ValueOrEnvField struct {
	Value ValueOrEnv
	Span  Span
}

// StringSliceField holds a literal-only TOML string array and its source span.
type StringSliceField struct {
	Elems []StringField
	Span  Span
}

// TokenEntry holds one parsed [[token]] block.
type TokenEntry struct {
	Span      Span
	Name      StringField
	Role      StringField
	SHA256    ValueOrEnvField
	ExpiresAt opt.Val[ValueOrEnvField]
}

// TokenIssuerEntry holds one parsed [[token_issuer]] block.
type TokenIssuerEntry struct {
	Span        Span
	Name        StringField
	Issuer      ValueOrEnvField
	JWKSURL     ValueOrEnvField
	Audience    ValueOrEnvField
	Subject     opt.Val[ValueOrEnvField]
	Roles       StringSliceField
	RoleClaim   opt.Val[ValueOrEnvField]
	TenantType  opt.Val[StringField]
	TenantClaim opt.Val[ValueOrEnvField]
}

// Manifest is the parsed Stage-1 representation of an auth.toml file.
type Manifest struct {
	Version      int64
	Tokens       []TokenEntry
	TokenIssuers []TokenIssuerEntry
}

// lineIndex maps byte offsets in data to 1-based (Line, Column) positions in
// O(log L) time after one linear pass.
type lineIndex struct {
	starts []int
	size   int
}

var newlineByte = []byte{'\n'}

func newLineIndex(data []byte) lineIndex {
	starts := make([]int, 1, bytes.Count(data, newlineByte)+1)
	rem := data
	off := 0
	for {
		i := bytes.IndexByte(rem, '\n')
		if i < 0 {
			break
		}
		off += i + 1
		starts = append(starts, off)
		rem = rem[i+1:]
	}
	return lineIndex{starts: starts, size: len(data)}
}

func (li lineIndex) at(offset int) Span {
	if offset < 0 {
		offset = 0
	}
	if offset > li.size {
		offset = li.size
	}
	idx, found := slices.BinarySearch(li.starts, offset)
	if !found {
		idx--
	}
	if idx < 0 {
		idx = 0
	}
	return Span{Line: idx + 1, Column: offset - li.starts[idx] + 1}
}

func (li lineIndex) eof() Span { return li.at(li.size) }

type sectionKind uint8

const (
	sectionTop sectionKind = iota
	sectionToken
	sectionIssuer
	sectionInvalid
)

const (
	topKeyVersion uint8 = 1 << iota
	topKeyToken
	topKeyTokenIssuer
)

const (
	tokKeyName uint8 = 1 << iota
	tokKeyRole
	tokKeySHA256
	tokKeyExpiresAt
)

const (
	issKeyName uint16 = 1 << iota
	issKeyIssuer
	issKeyJWKSURL
	issKeyAudience
	issKeySubject
	issKeyRoles
	issKeyRoleClaim
	issKeyTenantType
	issKeyTenantClaim
)

type tokenBuilder struct {
	entry     TokenEntry
	seen      uint8
	validName opt.Val[types.ValidName]
}

type issuerBuilder struct {
	entry     TokenIssuerEntry
	seen      uint16
	validName opt.Val[types.ValidName]
	overflow  bool
}

type manifestParser struct {
	data   []byte
	lines  lineIndex
	p      *unstable.Parser
	diags  []Diagnostic
	m      Manifest
	hasVer bool

	section     sectionKind
	topSeen     uint8
	issuerCount int
	curToken    tokenBuilder
	curIssuer   issuerBuilder
	lastSpan    Span
}

// Parse parses data as a strict TOML v1.0.0 auth.toml manifest. It rejects
// files larger than MaxManifestBytes with SIZE_LIMIT_EXCEEDED and never quotes
// input bytes in diagnostics.
func Parse(data []byte) (Manifest, []Diagnostic) {
	if len(data) > MaxManifestBytes {
		return Manifest{}, []Diagnostic{{
			Span:    Span{Line: 1, Column: 1},
			Kind:    EntryFile,
			Reason:  reasons.SizeLimitExceeded,
			Message: dberr.Sprintf("auth manifest has %d bytes, more than the limit of %d bytes", len(data), MaxManifestBytes),
		}}
	}
	if !utf8.Valid(data) {
		return Manifest{}, []Diagnostic{{
			Span:    Span{Line: 1, Column: 1},
			Kind:    EntryFile,
			Reason:  reasons.InvalidValue,
			Message: dberr.Const("auth manifest is not valid UTF-8"),
		}}
	}
	var p unstable.Parser
	p.Reset(data)
	mp := manifestParser{
		data:     data,
		lines:    newLineIndex(data),
		p:        &p,
		m:        Manifest{Tokens: []TokenEntry{}, TokenIssuers: []TokenIssuerEntry{}},
		lastSpan: Span{Line: 1, Column: 1},
	}
	for p.NextExpression() {
		expr := p.Expression()
		switch expr.Kind {
		case unstable.ArrayTable:
			span := mp.headerSpan(expr)
			mp.lastSpan = span
			mp.finishSection()
			mp.startArrayTable(expr, span)
		case unstable.Table:
			span := mp.headerSpan(expr)
			mp.lastSpan = span
			mp.finishSection()
			mp.section = sectionInvalid
			mp.addFileDiag(span, reasons.InvalidValue, dberr.Const("tables are not allowed; use [[token]] or [[token_issuer]]"))
		case unstable.KeyValue:
			mp.lastSpan = mp.spanOf(expr.Raw)
			mp.handleKeyValue(expr)
		case unstable.Comment:
			mp.lastSpan = mp.spanOf(expr.Raw)
		case unstable.Invalid, unstable.Key, unstable.Array, unstable.InlineTable,
			unstable.String, unstable.Bool, unstable.Float, unstable.Integer,
			unstable.LocalDate, unstable.LocalTime, unstable.LocalDateTime, unstable.DateTime:
			span := mp.spanOf(expr.Raw)
			mp.lastSpan = span
			mp.addFileDiag(span, reasons.InvalidValue, dberr.Const("unexpected TOML expression"))
		}
	}
	if err := p.Error(); err != nil {
		mp.addFileDiag(mp.errorSpan(err), reasons.InvalidValue, dberr.Const("auth manifest is not valid TOML"))
		return Manifest{}, mp.diags
	}
	mp.finishSection()
	if !mp.hasVer {
		mp.addFileDiag(Span{Line: 1, Column: 1}, reasons.InvalidValue, dberr.Const("auth manifest must specify version = 1"))
	}
	if len(mp.diags) > 0 {
		return Manifest{}, mp.diags
	}
	return mp.m, nil
}

func (mp *manifestParser) spanOf(r unstable.Range) Span {
	return mp.lines.at(int(r.Offset))
}

func (mp *manifestParser) errorSpan(err error) Span {
	pe, ok := errors.AsType[*unstable.ParserError](err)
	if !ok {
		return mp.lastSpan
	}
	hl := pe.Highlight
	if len(hl) == 0 {
		return mp.lines.eof()
	}
	offset := cap(mp.data) - cap(hl)
	if offset < 0 || offset+len(hl) > len(mp.data) {
		return mp.lastSpan
	}
	return mp.lines.at(offset)
}

func (mp *manifestParser) addFileDiag(span Span, reason reasons.Error, msg dberr.Msg) {
	mp.diags = append(mp.diags, Diagnostic{
		Span:    span,
		Kind:    EntryFile,
		Reason:  reason,
		Message: msg,
	})
}

func (mp *manifestParser) addEntryDiag(span Span, kind EntryKind, name opt.Val[types.ValidName], reason reasons.Error, msg dberr.Msg) {
	mp.diags = append(mp.diags, Diagnostic{
		Span:    span,
		Kind:    kind,
		Name:    name,
		Reason:  reason,
		Message: msg,
	})
}

func (mp *manifestParser) nodeSpan(val *unstable.Node, fallback Span) Span {
	if val.Raw.Length == 0 {
		return fallback
	}
	return mp.spanOf(val.Raw)
}

func (mp *manifestParser) sectionDiagTarget() (EntryKind, opt.Val[types.ValidName]) {
	switch mp.section {
	case sectionToken:
		return EntryToken, mp.curToken.validName
	case sectionIssuer:
		return EntryTokenIssuer, mp.curIssuer.validName
	case sectionTop, sectionInvalid:
		return EntryFile, opt.None[types.ValidName]()
	}
	return EntryFile, opt.None[types.ValidName]()
}

// headerSpan recovers the opening '[' or '[[' span of a Table or ArrayTable
// header because go-toml leaves Raw empty on those nodes.
func (mp *manifestParser) headerSpan(expr *unstable.Node) Span {
	if expr.Raw.Length > 0 {
		return mp.spanOf(expr.Raw)
	}
	it := expr.Key()
	if !it.Next() {
		return mp.lastSpan
	}
	r := it.Node().Raw
	if r.Length == 0 {
		return mp.lastSpan
	}
	i := int(r.Offset)
	if i < 0 || i > len(mp.data) {
		return mp.lastSpan
	}
	for i > 0 && (mp.data[i-1] == ' ' || mp.data[i-1] == '\t') {
		i--
	}
	want := 1
	if expr.Kind == unstable.ArrayTable {
		want = 2
	}
	found := 0
	for i > 0 && mp.data[i-1] == '[' && found < want {
		i--
		found++
	}
	if found != want {
		return mp.lines.at(int(r.Offset))
	}
	return mp.lines.at(i)
}

func (mp *manifestParser) startArrayTable(expr *unstable.Node, span Span) {
	key, single, badEsc := mp.singleKey(expr)
	if off, bad := badEsc.Get(); bad {
		mp.addFileDiag(mp.lines.at(off), reasons.InvalidValue, dberr.Const("array-of-tables header key uses an escape sequence not permitted in TOML v1.0.0"))
		mp.section = sectionInvalid
		return
	}
	if !single {
		mp.section = sectionInvalid
		mp.addFileDiag(span, reasons.InvalidValue, dberr.Const("dotted array-of-tables headers are not allowed; use [[token]] or [[token_issuer]]"))
		return
	}
	switch string(key) {
	case "token":
		mp.section = sectionToken
		mp.curToken = tokenBuilder{
			entry: TokenEntry{Span: span},
		}
	case "token_issuer":
		mp.section = sectionIssuer
		overflow := mp.issuerCount >= MaxTokenIssuers
		mp.issuerCount++
		if overflow {
			mp.addEntryDiag(span, EntryTokenIssuer, opt.None[types.ValidName](), reasons.InvalidValue, dberr.Sprintf("manifest exceeds the limit of %d token_issuer entries", MaxTokenIssuers))
		}
		mp.curIssuer = issuerBuilder{
			entry:    TokenIssuerEntry{Span: span},
			overflow: overflow,
		}
	default:
		mp.section = sectionInvalid
		mp.addFileDiag(span, reasons.InvalidValue, dberr.Const("unknown array-of-tables header; use [[token]] or [[token_issuer]]"))
	}
}

func (mp *manifestParser) finishSection() {
	switch mp.section {
	case sectionTop, sectionInvalid:
	case sectionToken:
		b := &mp.curToken
		for _, req := range []struct {
			bit uint8
			msg dberr.ConstMsg
		}{
			{tokKeyName, "token entry is missing required key name"},
			{tokKeyRole, "token entry is missing required key role"},
			{tokKeySHA256, "token entry is missing required key sha256"},
		} {
			if b.seen&req.bit == 0 {
				mp.addEntryDiag(b.entry.Span, EntryToken, b.validName, reasons.InvalidValue, dberr.Const(req.msg))
			}
		}
		if len(mp.diags) == 0 {
			mp.m.Tokens = append(mp.m.Tokens, b.entry)
		}
		mp.curToken = tokenBuilder{}
	case sectionIssuer:
		b := &mp.curIssuer
		for _, req := range []struct {
			bit uint16
			msg dberr.ConstMsg
		}{
			{issKeyName, "token_issuer entry is missing required key name"},
			{issKeyIssuer, "token_issuer entry is missing required key issuer"},
			{issKeyJWKSURL, "token_issuer entry is missing required key jwks_url"},
			{issKeyAudience, "token_issuer entry is missing required key audience"},
			{issKeyRoles, "token_issuer entry is missing required key roles"},
		} {
			if b.seen&req.bit == 0 {
				mp.addEntryDiag(b.entry.Span, EntryTokenIssuer, b.validName, reasons.InvalidValue, dberr.Const(req.msg))
			}
		}
		if !b.overflow && len(mp.diags) == 0 {
			mp.m.TokenIssuers = append(mp.m.TokenIssuers, b.entry)
		}
		mp.curIssuer = issuerBuilder{}
	}
}

func (mp *manifestParser) handleKeyValue(expr *unstable.Node) {
	span := mp.spanOf(expr.Raw)
	kind, name := mp.sectionDiagTarget()
	key, single, badEsc := mp.singleKey(expr)
	if off, bad := badEsc.Get(); bad {
		mp.addEntryDiag(mp.lines.at(off), kind, name, reasons.InvalidValue, dberr.Const("key name uses an escape sequence not permitted in TOML v1.0.0"))
		return
	}
	val := expr.Value()
	if val == nil {
		mp.addFileDiag(span, reasons.InvalidValue, dberr.Const("key is missing a value"))
		return
	}
	switch mp.section {
	case sectionTop:
		mp.handleTopKey(span, key, single, val)
	case sectionToken:
		mp.handleTokenKey(span, key, single, val)
	case sectionIssuer:
		mp.handleIssuerKey(span, key, single, val)
	case sectionInvalid:
	}
}

func (mp *manifestParser) handleTopKey(span Span, key []byte, single bool, val *unstable.Node) {
	if !single {
		mp.addFileDiag(span, reasons.InvalidValue, dberr.Const("dotted keys are not allowed at top level"))
		return
	}
	switch string(key) {
	case "version":
		if mp.topSeen&topKeyVersion != 0 {
			mp.addFileDiag(span, reasons.InvalidValue, dberr.Const("duplicate top-level key"))
			return
		}
		mp.topSeen |= topKeyVersion
		mp.hasVer = true
		v, ok := mp.parseStrictInt(val)
		if !ok {
			mp.addFileDiag(span, reasons.InvalidValue, dberr.Const("version must be the integer 1"))
			return
		}
		if v != 1 {
			mp.addFileDiag(span, reasons.InvalidValue, dberr.Const("version must be 1"))
			return
		}
		mp.m.Version = v
	case "token":
		if mp.topSeen&topKeyToken != 0 {
			mp.addFileDiag(span, reasons.InvalidValue, dberr.Const("duplicate top-level key"))
			return
		}
		mp.topSeen |= topKeyToken
		mp.addFileDiag(span, reasons.InvalidValue, dberr.Const("token must be declared as [[token]], not a top-level key"))
	case "token_issuer":
		if mp.topSeen&topKeyTokenIssuer != 0 {
			mp.addFileDiag(span, reasons.InvalidValue, dberr.Const("duplicate top-level key"))
			return
		}
		mp.topSeen |= topKeyTokenIssuer
		mp.addFileDiag(span, reasons.InvalidValue, dberr.Const("token_issuer must be declared as [[token_issuer]], not a top-level key"))
	default:
		mp.addFileDiag(span, reasons.InvalidValue, dberr.Const("unknown top-level key"))
	}
}

func (mp *manifestParser) handleTokenKey(span Span, key []byte, single bool, val *unstable.Node) {
	b := &mp.curToken
	if !single {
		mp.addEntryDiag(span, EntryToken, b.validName, reasons.InvalidValue, dberr.Const("dotted keys are not allowed in [[token]]"))
		return
	}
	switch string(key) {
	case "name":
		if b.seen&tokKeyName != 0 {
			mp.addEntryDiag(span, EntryToken, b.validName, reasons.InvalidValue, dberr.Const("duplicate key in [[token]]"))
			return
		}
		b.seen |= tokKeyName
		sf, ok := mp.parseStringField(val, span, EntryToken, b.validName, keyMsgsName)
		if !ok {
			return
		}
		b.entry.Name = sf
		if vn, err := types.ParseName("token", sf.Value.Raw()); err == nil {
			b.validName = opt.Some(vn)
		}
	case "role":
		if b.seen&tokKeyRole != 0 {
			mp.addEntryDiag(span, EntryToken, b.validName, reasons.InvalidValue, dberr.Const("duplicate key in [[token]]"))
			return
		}
		b.seen |= tokKeyRole
		if sf, ok := mp.parseStringField(val, span, EntryToken, b.validName, keyMsgsRole); ok {
			b.entry.Role = sf
		}
	case "sha256":
		if b.seen&tokKeySHA256 != 0 {
			mp.addEntryDiag(span, EntryToken, b.validName, reasons.InvalidValue, dberr.Const("duplicate key in [[token]]"))
			return
		}
		b.seen |= tokKeySHA256
		if vf, ok := mp.parseValueOrEnvField(val, span, EntryToken, b.validName, "sha256"); ok {
			b.entry.SHA256 = vf
		}
	case "expires_at":
		if b.seen&tokKeyExpiresAt != 0 {
			mp.addEntryDiag(span, EntryToken, b.validName, reasons.InvalidValue, dberr.Const("duplicate key in [[token]]"))
			return
		}
		b.seen |= tokKeyExpiresAt
		if vf, ok := mp.parseValueOrEnvField(val, span, EntryToken, b.validName, "expires_at"); ok {
			b.entry.ExpiresAt = opt.Some(vf)
		}
	default:
		mp.addEntryDiag(span, EntryToken, b.validName, reasons.InvalidValue, dberr.Const("unknown key in [[token]]"))
	}
}

func (mp *manifestParser) handleIssuerKey(span Span, key []byte, single bool, val *unstable.Node) {
	b := &mp.curIssuer
	if !single {
		mp.addEntryDiag(span, EntryTokenIssuer, b.validName, reasons.InvalidValue, dberr.Const("dotted keys are not allowed in [[token_issuer]]"))
		return
	}
	switch string(key) {
	case "name":
		if b.seen&issKeyName != 0 {
			mp.addEntryDiag(span, EntryTokenIssuer, b.validName, reasons.InvalidValue, dberr.Const("duplicate key in [[token_issuer]]"))
			return
		}
		b.seen |= issKeyName
		sf, ok := mp.parseStringField(val, span, EntryTokenIssuer, b.validName, keyMsgsName)
		if !ok {
			return
		}
		b.entry.Name = sf
		if vn, err := types.ParseName("token issuer", sf.Value.Raw()); err == nil {
			b.validName = opt.Some(vn)
		}
	case "issuer":
		if b.seen&issKeyIssuer != 0 {
			mp.addEntryDiag(span, EntryTokenIssuer, b.validName, reasons.InvalidValue, dberr.Const("duplicate key in [[token_issuer]]"))
			return
		}
		b.seen |= issKeyIssuer
		if vf, ok := mp.parseValueOrEnvField(val, span, EntryTokenIssuer, b.validName, "issuer"); ok {
			b.entry.Issuer = vf
		}
	case "jwks_url":
		if b.seen&issKeyJWKSURL != 0 {
			mp.addEntryDiag(span, EntryTokenIssuer, b.validName, reasons.InvalidValue, dberr.Const("duplicate key in [[token_issuer]]"))
			return
		}
		b.seen |= issKeyJWKSURL
		if vf, ok := mp.parseValueOrEnvField(val, span, EntryTokenIssuer, b.validName, "jwks_url"); ok {
			b.entry.JWKSURL = vf
		}
	case "audience":
		if b.seen&issKeyAudience != 0 {
			mp.addEntryDiag(span, EntryTokenIssuer, b.validName, reasons.InvalidValue, dberr.Const("duplicate key in [[token_issuer]]"))
			return
		}
		b.seen |= issKeyAudience
		if vf, ok := mp.parseValueOrEnvField(val, span, EntryTokenIssuer, b.validName, "audience"); ok {
			b.entry.Audience = vf
		}
	case "subject":
		if b.seen&issKeySubject != 0 {
			mp.addEntryDiag(span, EntryTokenIssuer, b.validName, reasons.InvalidValue, dberr.Const("duplicate key in [[token_issuer]]"))
			return
		}
		b.seen |= issKeySubject
		if vf, ok := mp.parseValueOrEnvField(val, span, EntryTokenIssuer, b.validName, "subject"); ok {
			b.entry.Subject = opt.Some(vf)
		}
	case "roles":
		if b.seen&issKeyRoles != 0 {
			mp.addEntryDiag(span, EntryTokenIssuer, b.validName, reasons.InvalidValue, dberr.Const("duplicate key in [[token_issuer]]"))
			return
		}
		b.seen |= issKeyRoles
		if sf, ok := mp.parseRolesField(val, span, EntryTokenIssuer, b.validName); ok {
			b.entry.Roles = sf
		}
	case "role_claim":
		if b.seen&issKeyRoleClaim != 0 {
			mp.addEntryDiag(span, EntryTokenIssuer, b.validName, reasons.InvalidValue, dberr.Const("duplicate key in [[token_issuer]]"))
			return
		}
		b.seen |= issKeyRoleClaim
		if vf, ok := mp.parseValueOrEnvField(val, span, EntryTokenIssuer, b.validName, "role_claim"); ok {
			b.entry.RoleClaim = opt.Some(vf)
		}
	case "tenant_type":
		if b.seen&issKeyTenantType != 0 {
			mp.addEntryDiag(span, EntryTokenIssuer, b.validName, reasons.InvalidValue, dberr.Const("duplicate key in [[token_issuer]]"))
			return
		}
		b.seen |= issKeyTenantType
		if sf, ok := mp.parseStringField(val, span, EntryTokenIssuer, b.validName, keyMsgsTenantType); ok {
			b.entry.TenantType = opt.Some(sf)
		}
	case "tenant_claim":
		if b.seen&issKeyTenantClaim != 0 {
			mp.addEntryDiag(span, EntryTokenIssuer, b.validName, reasons.InvalidValue, dberr.Const("duplicate key in [[token_issuer]]"))
			return
		}
		b.seen |= issKeyTenantClaim
		if vf, ok := mp.parseValueOrEnvField(val, span, EntryTokenIssuer, b.validName, "tenant_claim"); ok {
			b.entry.TenantClaim = opt.Some(vf)
		}
	default:
		mp.addEntryDiag(span, EntryTokenIssuer, b.validName, reasons.InvalidValue, dberr.Const("unknown key in [[token_issuer]]"))
	}
}

func (mp *manifestParser) parseStrictInt(val *unstable.Node) (int64, bool) {
	if val.Kind != unstable.Integer {
		return 0, false
	}
	raw := strings.ReplaceAll(string(val.Data), "_", "")
	v, err := strconv.ParseInt(raw, 0, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

type stringKeyMsgs struct {
	notString dberr.ConstMsg
	badEscape dberr.ConstMsg
}

var (
	keyMsgsName = stringKeyMsgs{
		notString: "key name must be a literal TOML string",
		badEscape: "key name uses an escape sequence not permitted in TOML v1.0.0",
	}
	keyMsgsRole = stringKeyMsgs{
		notString: "key role must be a literal TOML string",
		badEscape: "key role uses an escape sequence not permitted in TOML v1.0.0",
	}
	keyMsgsTenantType = stringKeyMsgs{
		notString: "key tenant_type must be a literal TOML string",
		badEscape: "key tenant_type uses an escape sequence not permitted in TOML v1.0.0",
	}
	keyMsgsRoles = stringKeyMsgs{
		notString: "key roles must be a literal TOML string",
		badEscape: "key roles uses an escape sequence not permitted in TOML v1.0.0",
	}
)

func (mp *manifestParser) parseStringField(val *unstable.Node, fallback Span, kind EntryKind, name opt.Val[types.ValidName], msgs stringKeyMsgs) (StringField, bool) {
	span := mp.nodeSpan(val, fallback)
	if val.Kind != unstable.String {
		mp.addEntryDiag(span, kind, name, reasons.InvalidValue, dberr.Const(msgs.notString))
		return StringField{}, false
	}
	if off, bad := mp.disallowedEscapeOffset(val.Raw); bad {
		mp.addEntryDiag(mp.lines.at(off), kind, name, reasons.InvalidValue, dberr.Const(msgs.badEscape))
		return StringField{}, false
	}
	return StringField{Value: NewSecretText(string(val.Data)), Span: span}, true
}

func (mp *manifestParser) parseRolesField(val *unstable.Node, fallback Span, kind EntryKind, name opt.Val[types.ValidName]) (StringSliceField, bool) {
	span := mp.nodeSpan(val, fallback)
	if val.Kind != unstable.Array {
		mp.addEntryDiag(span, kind, name, reasons.InvalidValue, dberr.Const("key roles must be an array of TOML strings"))
		return StringSliceField{}, false
	}
	elems := []StringField{}
	okAll := true
	it := val.Children()
	for it.Next() {
		child := it.Node()
		if child.Kind == unstable.Comment {
			continue
		}
		sf, ok := mp.parseStringField(child, span, kind, name, keyMsgsRoles)
		if !ok {
			okAll = false
			continue
		}
		elems = append(elems, sf)
	}
	return StringSliceField{Elems: elems, Span: span}, okAll
}

func (mp *manifestParser) parseValueOrEnvField(val *unstable.Node, fallback Span, kind EntryKind, name opt.Val[types.ValidName], key dberr.ConstMsg) (ValueOrEnvField, bool) {
	span := mp.nodeSpan(val, fallback)
	switch val.Kind {
	case unstable.String:
		if off, bad := mp.disallowedEscapeOffset(val.Raw); bad {
			mp.addEntryDiag(mp.lines.at(off), kind, name, reasons.InvalidValue, dberr.Sprintf("key %s uses an escape sequence not permitted in TOML v1.0.0", dberr.Const(key)))
			return ValueOrEnvField{}, false
		}
		return ValueOrEnvField{Value: Literal(NewSecretText(string(val.Data))), Span: span}, true
	case unstable.InlineTable:
		if !mp.checkTOMLv1InlineTable(val.Raw, kind, name, key) {
			return ValueOrEnvField{}, false
		}
		var envNode *unstable.Node
		count := 0
		it := val.Children()
		for it.Next() {
			child := it.Node()
			if child.Kind == unstable.Comment {
				continue
			}
			count++
			if child.Kind != unstable.KeyValue {
				mp.addEntryDiag(span, kind, name, reasons.InvalidValue, dberr.Sprintf("key %s inline table must be { env = \"<VAR>\" }", dberr.Const(key)))
				return ValueOrEnvField{}, false
			}
			childKey, single, badEsc := mp.singleKey(child)
			if off, bad := badEsc.Get(); bad {
				mp.addEntryDiag(mp.lines.at(off), kind, name, reasons.InvalidValue, dberr.Sprintf("key %s inline table key uses an escape sequence not permitted in TOML v1.0.0", dberr.Const(key)))
				return ValueOrEnvField{}, false
			}
			if !single || string(childKey) != "env" {
				mp.addEntryDiag(mp.spanOf(child.Raw), kind, name, reasons.InvalidValue, dberr.Sprintf("key %s inline table must contain only the key env", dberr.Const(key)))
				return ValueOrEnvField{}, false
			}
			envNode = child.Value()
		}
		if count != 1 || envNode == nil {
			mp.addEntryDiag(span, kind, name, reasons.InvalidValue, dberr.Sprintf("key %s inline table must be { env = \"<VAR>\" }", dberr.Const(key)))
			return ValueOrEnvField{}, false
		}
		envSpan := mp.nodeSpan(envNode, span)
		if envNode.Kind != unstable.String {
			mp.addEntryDiag(envSpan, kind, name, reasons.InvalidValue, dberr.Sprintf("key %s env reference must be a TOML string", dberr.Const(key)))
			return ValueOrEnvField{}, false
		}
		if off, bad := mp.disallowedEscapeOffset(envNode.Raw); bad {
			mp.addEntryDiag(mp.lines.at(off), kind, name, reasons.InvalidValue, dberr.Sprintf("key %s uses an escape sequence not permitted in TOML v1.0.0", dberr.Const(key)))
			return ValueOrEnvField{}, false
		}
		ev, err := ParseEnvVarName(string(envNode.Data))
		if err != nil {
			mp.addEntryDiag(envSpan, kind, name, reasons.InvalidValue, dberr.Sprintf("key %s env variable name must match ^[A-Z_][A-Z0-9_]*$", dberr.Const(key)))
			return ValueOrEnvField{}, false
		}
		return ValueOrEnvField{Value: EnvRef(ev), Span: span}, true
	case unstable.Invalid, unstable.Comment, unstable.Key, unstable.Table, unstable.ArrayTable,
		unstable.KeyValue, unstable.Array, unstable.Bool, unstable.Float, unstable.Integer,
		unstable.LocalDate, unstable.LocalTime, unstable.LocalDateTime, unstable.DateTime:
		mp.addEntryDiag(span, kind, name, reasons.InvalidValue, dberr.Sprintf("key %s must be a TOML string or { env = \"<VAR>\" }", dberr.Const(key)))
		return ValueOrEnvField{}, false
	}
	mp.addEntryDiag(span, kind, name, reasons.InvalidValue, dberr.Sprintf("key %s must be a TOML string or { env = \"<VAR>\" }", dberr.Const(key)))
	return ValueOrEnvField{}, false
}

// disallowedEscapeOffset returns the byte offset of the first TOML v1.1.0-only
// escape sequence (\e or \x) inside a double-quoted basic string or quoted key.
func (mp *manifestParser) disallowedEscapeOffset(r unstable.Range) (int, bool) {
	raw := mp.p.Raw(r)
	if len(raw) < 2 || raw[0] != '"' {
		return 0, false
	}
	start := 1
	end := len(raw) - 1
	if len(raw) >= 6 && raw[1] == '"' && raw[2] == '"' {
		start = 3
		end = len(raw) - 3
	}
	for i := start; i < end; i++ {
		if raw[i] != '\\' || i+1 >= end {
			continue
		}
		next := raw[i+1]
		if next == 'e' || next == 'x' {
			return int(r.Offset) + i, true
		}
		i++
	}
	return 0, false
}

// checkTOMLv1InlineTable rejects newlines, carriage returns, comments, and
// trailing commas inside an inline table starting at r.Offset (TOML v1.0.0).
func (mp *manifestParser) checkTOMLv1InlineTable(r unstable.Range, kind EntryKind, name opt.Val[types.ValidName], key dberr.ConstMsg) bool {
	i := int(r.Offset)
	if i >= len(mp.data) || mp.data[i] != '{' {
		return true
	}
	i++
	var lastNonSpace byte
	depth := 1
	for i < len(mp.data) && depth > 0 {
		b := mp.data[i]
		switch b {
		case '\n', '\r', '#':
			mp.addEntryDiag(mp.lines.at(i), kind, name, reasons.InvalidValue, dberr.Sprintf("key %s inline table is not valid TOML v1.0.0", dberr.Const(key)))
			return false
		case '"':
			end, ok := skipBasicString(mp.data, i)
			if !ok {
				mp.addEntryDiag(mp.lines.at(i), kind, name, reasons.InvalidValue, dberr.Sprintf("key %s inline table is not valid TOML v1.0.0", dberr.Const(key)))
				return false
			}
			i = end
			lastNonSpace = '"'
			continue
		case '\'':
			end, ok := skipLiteralString(mp.data, i)
			if !ok {
				mp.addEntryDiag(mp.lines.at(i), kind, name, reasons.InvalidValue, dberr.Sprintf("key %s inline table is not valid TOML v1.0.0", dberr.Const(key)))
				return false
			}
			i = end
			lastNonSpace = '\''
			continue
		case '{':
			depth++
			lastNonSpace = b
		case '}':
			if depth == 1 && lastNonSpace == ',' {
				mp.addEntryDiag(mp.lines.at(i), kind, name, reasons.InvalidValue, dberr.Sprintf("key %s inline table must not have a trailing comma in TOML v1.0.0", dberr.Const(key)))
				return false
			}
			depth--
			lastNonSpace = b
		case ' ', '\t':
		default:
			lastNonSpace = b
		}
		i++
	}
	return true
}

func skipBasicString(data []byte, start int) (int, bool) {
	if start+2 < len(data) && data[start+1] == '"' && data[start+2] == '"' {
		i := start + 3
		for i+2 < len(data) {
			if data[i] == '\\' {
				if i+1 >= len(data) {
					return 0, false
				}
				i += 2
				continue
			}
			if data[i] == '"' && data[i+1] == '"' && data[i+2] == '"' {
				i += 3
				for extra := 0; extra < 2 && i < len(data) && data[i] == '"'; extra++ {
					i++
				}
				return i, true
			}
			i++
		}
		return 0, false
	}
	i := start + 1
	for i < len(data) {
		if data[i] == '\\' {
			if i+1 >= len(data) {
				return 0, false
			}
			i += 2
			continue
		}
		if data[i] == '\n' || data[i] == '\r' {
			return 0, false
		}
		if data[i] == '"' {
			return i + 1, true
		}
		i++
	}
	return 0, false
}

func skipLiteralString(data []byte, start int) (int, bool) {
	if start+2 < len(data) && data[start+1] == '\'' && data[start+2] == '\'' {
		i := start + 3
		for i+2 < len(data) {
			if data[i] == '\'' && data[i+1] == '\'' && data[i+2] == '\'' {
				i += 3
				for extra := 0; extra < 2 && i < len(data) && data[i] == '\''; extra++ {
					i++
				}
				return i, true
			}
			i++
		}
		return 0, false
	}
	i := start + 1
	for i < len(data) {
		if data[i] == '\n' || data[i] == '\r' {
			return 0, false
		}
		if data[i] == '\'' {
			return i + 1, true
		}
		i++
	}
	return 0, false
}

func (mp *manifestParser) singleKey(n *unstable.Node) (key []byte, single bool, badEscape opt.Val[int]) {
	it := n.Key()
	count := 0
	for it.Next() {
		kn := it.Node()
		if off, bad := mp.disallowedEscapeOffset(kn.Raw); bad {
			return nil, false, opt.Some(off)
		}
		if count == 0 {
			key = kn.Data
		}
		count++
	}
	if count != 1 {
		return nil, false, opt.None[int]()
	}
	return key, true, opt.None[int]()
}
