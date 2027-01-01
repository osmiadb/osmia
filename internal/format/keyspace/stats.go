package keyspace

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
)

// StatementStatsMaxStatementBytes is the maximum byte length of the truncated
// normalized SQL text stored in a statement_stats value.
const StatementStatsMaxStatementBytes = 4096

// statementStatsCutoff is the 8-byte key suffix reserved for the shard-local
// minimum visible period cutoff key of statement_stats (0x07). Because
// math.MaxInt64 is not aligned to ids.StatsPeriodMicros, no valid row key can
// share this prefix.
var statementStatsCutoff = [8]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}

const (
	tenantStatsRowMark          byte = 0x00
	tenantStatsOtherMark        byte = 0x01
	tenantStatsMinVisibleMark   byte = 0x10
	tenantStatsValueSize             = 10 * 8
	statementStatsValueMinFixed      = 1 + 12*8
	statsPartNone               byte = 0x00
	statsPartSome               byte = 0x01
	stmtFlagHasStatement        byte = 1 << 0
	stmtFlagTruncated           byte = 1 << 1
	stmtKnownFlags                   = stmtFlagHasStatement | stmtFlagTruncated
)

// StatementStatsRow identifies which row within a period a StatementStatsKey
// selects: either StatementStatsShape or StatementStatsOther. A tag without a
// fingerprint cannot be represented.
//
//sumtype:decl
type StatementStatsRow interface {
	statementStatsRow()
}

// StatementStatsShape identifies a normalized SQL shape row, optionally scoped
// to a request tag.
type StatementStatsShape struct {
	Tag         opt.Val[ids.Tag]
	Fingerprint ids.StatementFingerprint
}

// StatementStatsOther identifies the per-period overflow ("other") row
// (tag = NULL, fingerprint = NULL).
type StatementStatsOther struct{}

func (StatementStatsShape) statementStatsRow() {}
func (StatementStatsOther) statementStatsRow() {}

// StatementStatsKey identifies one row of statement_stats (0x07) on a shard.
// All five parts of the key kind are encoded in order: period_start, tag,
// fingerprint, grpc_code, and reason. A nil Row is rejected by
// EncodeStatementStatsKey. GRPCCode == 0 (OK) requires Reason to be absent.
type StatementStatsKey struct {
	PeriodStart ids.StatsPeriodStart
	Row         StatementStatsRow
	GRPCCode    uint32
	Reason      opt.Val[string]
}

// IsOther reports whether k is the per-period overflow ("other") row.
func (k StatementStatsKey) IsOther() bool {
	_, ok := k.Row.(StatementStatsOther)
	return ok
}

// StatementStatsSpan returns the span of all statement_stats keys (0x07),
// including the shard-local minimum visible period cutoff key.
func StatementStatsSpan() Span { return keyenc.PrefixSpan(keys.StatementStats.Tag()) }

// StatementStatsPeriodSpan returns the span of all statement_stats row keys
// for periodStart. It fails when periodStart is not aligned to a 10-minute
// UTC boundary.
func StatementStatsPeriodSpan(periodStart ids.StatsPeriodStart) (Span, error) {
	if !periodStart.IsAligned() {
		return Span{}, fmt.Errorf("encode statement_stats period span: period start %d is not aligned to %d microseconds", periodStart, ids.StatsPeriodMicros)
	}
	return keyenc.PrefixSpan(keyenc.AppendInt64Of(keys.StatementStats.Tag(), periodStart)), nil
}

// EncodeStatementStatsKey encodes k into a statement_stats (0x07) key.
func EncodeStatementStatsKey(k StatementStatsKey) ([]byte, error) {
	if !k.PeriodStart.IsAligned() {
		return nil, fmt.Errorf("encode a statement_stats key: period start %d is not aligned to %d microseconds", k.PeriodStart, ids.StatsPeriodMicros)
	}
	if k.Row == nil {
		return nil, fmt.Errorf("encode a statement_stats key: row is nil")
	}
	reason, hasReason := k.Reason.Get()
	if hasReason && reason == "" {
		return nil, fmt.Errorf("encode a statement_stats key: reason is present and empty")
	}
	if k.GRPCCode == 0 && hasReason {
		return nil, fmt.Errorf("encode a statement_stats key: gRPC code 0 cannot have a reason")
	}
	key := keyenc.AppendInt64Of(keys.StatementStats.Tag(), k.PeriodStart)
	switch r := k.Row.(type) {
	case StatementStatsShape:
		if tag, ok := r.Tag.Get(); ok {
			key = keyenc.AppendString(append(key, statsPartSome), tag.String())
		} else {
			key = append(key, statsPartNone)
		}
		key = append(key, statsPartSome)
		key = append(key, r.Fingerprint[:]...)
	case StatementStatsOther:
		key = append(key, statsPartNone, statsPartNone)
	default:
		return nil, fmt.Errorf("encode a statement_stats key: unexpected row type %T", k.Row)
	}
	key = keyenc.AppendUint(key, uint64(k.GRPCCode))
	if hasReason {
		key = keyenc.AppendString(append(key, statsPartSome), reason)
	} else {
		key = append(key, statsPartNone)
	}
	return key, nil
}

// DecodeStatementStatsKey decodes a statement_stats (0x07) row key. It
// rejects the shard-local minimum visible period cutoff key.
func DecodeStatementStatsKey(key []byte) (StatementStatsKey, error) {
	rest, err := keyenc.CutTag(key, keys.StatementStats)
	if err != nil {
		return StatementStatsKey{}, err
	}
	if len(rest) >= len(statementStatsCutoff) && bytes.Equal(rest[:len(statementStatsCutoff)], statementStatsCutoff[:]) {
		return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: key is the minVisiblePeriod cutoff")
	}
	pRaw, rest, err := keyenc.DecodeInt64(rest)
	if err != nil {
		return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: %w", err)
	}
	period := ids.StatsPeriodStart(pRaw)
	if !period.IsAligned() {
		return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: period start %d is not aligned to %d microseconds", period, ids.StatsPeriodMicros)
	}
	var k StatementStatsKey
	k.PeriodStart = period
	if len(rest) == 0 {
		return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: key ends before tag flag")
	}
	var tagVal opt.Val[ids.Tag]
	switch rest[0] {
	case statsPartNone:
		rest = rest[1:]
	case statsPartSome:
		var s string
		s, rest, err = keyenc.DecodeString(rest[1:])
		if err != nil {
			return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: tag: %w", err)
		}
		tag, perr := ids.ParseTag(s)
		if perr != nil {
			return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: %w", perr)
		}
		tagVal = opt.Some(tag)
	default:
		return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: invalid tag flag %#02x", rest[0])
	}
	if len(rest) == 0 {
		return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: key ends before fingerprint flag")
	}
	switch rest[0] {
	case statsPartNone:
		if tagVal.IsSome() {
			return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: tag is set without fingerprint")
		}
		k.Row = StatementStatsOther{}
		rest = rest[1:]
	case statsPartSome:
		if len(rest)-1 < ids.StatementFingerprintSize {
			return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: fingerprint has %d bytes, want %d", len(rest)-1, ids.StatementFingerprintSize)
		}
		var fp ids.StatementFingerprint
		copy(fp[:], rest[1:1+ids.StatementFingerprintSize])
		k.Row = StatementStatsShape{Tag: tagVal, Fingerprint: fp}
		rest = rest[1+ids.StatementFingerprintSize:]
	default:
		return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: invalid fingerprint flag %#02x", rest[0])
	}
	code, rest, err := keyenc.DecodeUint(rest)
	if err != nil {
		return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: gRPC code: %w", err)
	}
	if code > math.MaxUint32 {
		return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: gRPC code %d overflows uint32", code)
	}
	k.GRPCCode = uint32(code)
	if len(rest) == 0 {
		return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: key ends before reason flag")
	}
	switch rest[0] {
	case statsPartNone:
		rest = rest[1:]
	case statsPartSome:
		var reason string
		reason, rest, err = keyenc.DecodeString(rest[1:])
		if err != nil {
			return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: reason: %w", err)
		}
		if reason == "" {
			return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: reason is present and empty")
		}
		if k.GRPCCode == 0 {
			return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: gRPC code 0 cannot have a reason")
		}
		k.Reason = opt.Some(reason)
	default:
		return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: invalid reason flag %#02x", rest[0])
	}
	if len(rest) != 0 {
		return StatementStatsKey{}, fmt.Errorf("decode a statement_stats key: key has %d trailing bytes", len(rest))
	}
	return k, nil
}

// StatementStatsMinVisiblePeriodKey returns the shard-local metadata key
// holding the minimum visible period cutoff for statement_stats (0x07).
func StatementStatsMinVisiblePeriodKey() []byte {
	return append(keys.StatementStats.Tag(), statementStatsCutoff[:]...)
}

// DecodeStatementStatsMinVisiblePeriodKey verifies that key is the
// statement_stats minimum visible period cutoff key.
func DecodeStatementStatsMinVisiblePeriodKey(key []byte) error {
	rest, err := keyenc.CutTag(key, keys.StatementStats)
	if err != nil {
		return err
	}
	if len(rest) != len(statementStatsCutoff) || !bytes.Equal(rest, statementStatsCutoff[:]) {
		return fmt.Errorf("decode statement_stats minVisiblePeriod key: key does not match cutoff suffix")
	}
	return nil
}

// EncodeStatsPeriodValue encodes an aligned StatsPeriodStart as an 8-byte
// big-endian value for minimum visible period cutoff keys.
func EncodeStatsPeriodValue(p ids.StatsPeriodStart) ([]byte, error) {
	if !p.IsAligned() {
		return nil, fmt.Errorf("encode stats period value: period start %d is not aligned to %d microseconds", p, ids.StatsPeriodMicros)
	}
	return keyenc.AppendTime(make([]byte, 0, 8), p.EpochMicros()), nil
}

// DecodeStatsPeriodValue decodes an 8-byte aligned StatsPeriodStart value.
func DecodeStatsPeriodValue(value []byte) (ids.StatsPeriodStart, error) {
	if len(value) != 8 {
		return 0, fmt.Errorf("decode stats period value: value has %d bytes, want 8", len(value))
	}
	p := ids.StatsPeriodStart(keyenc.DecodeTime(value))
	if !p.IsAligned() {
		return 0, fmt.Errorf("decode stats period value: period start %d is not aligned to %d microseconds", p, ids.StatsPeriodMicros)
	}
	return p, nil
}

// StatementStatsValue holds the non-key columns of a statement_stats (0x07)
// row.
type StatementStatsValue struct {
	Statement            opt.Val[string]
	StatementTruncated   bool
	ExecutionCount       uint64
	TotalTimeUs          uint64
	MaxTimeUs            uint64
	MaxTimeTraceID       ids.TraceID
	TotalMatchedCount    uint64
	TotalChangedCount    uint64
	RowErrorCount        uint64
	MaxValueBytes        uint64
	MaxMemoryBytes       uint64
	MaxScanBytes         uint64
	MaxPageOrderKeyBytes uint64
	MaxWriteBytes        uint64
	MaxReadRecordBytes   uint64
}

// EncodeStatementStatsValue encodes v into a statement_stats (0x07) value.
func EncodeStatementStatsValue(v StatementStatsValue) ([]byte, error) {
	stmt, hasStmt := v.Statement.Get()
	if !hasStmt && v.StatementTruncated {
		return nil, fmt.Errorf("encode a statement_stats value: truncated is set without statement")
	}
	if hasStmt {
		if len(stmt) > StatementStatsMaxStatementBytes {
			return nil, fmt.Errorf("encode a statement_stats value: statement has %d bytes, over limit %d", len(stmt), StatementStatsMaxStatementBytes)
		}
		if !utf8.ValidString(stmt) {
			return nil, fmt.Errorf("encode a statement_stats value: statement is not valid UTF-8")
		}
	}
	var flags byte
	extra := keyenc.FieldSize(len(string(v.MaxTimeTraceID)))
	if hasStmt {
		flags |= stmtFlagHasStatement
		extra += keyenc.FieldSize(len(stmt))
	}
	if v.StatementTruncated {
		flags |= stmtFlagTruncated
	}
	out := make([]byte, 0, statementStatsValueMinFixed+extra)
	out = append(out, flags)
	for _, n := range []uint64{
		v.ExecutionCount, v.TotalTimeUs, v.MaxTimeUs,
		v.TotalMatchedCount, v.TotalChangedCount, v.RowErrorCount,
		v.MaxValueBytes, v.MaxMemoryBytes, v.MaxScanBytes,
		v.MaxPageOrderKeyBytes, v.MaxWriteBytes, v.MaxReadRecordBytes,
	} {
		out = binary.BigEndian.AppendUint64(out, n)
	}
	if hasStmt {
		out = keyenc.AppendField(out, stmt)
	}
	out = keyenc.AppendField(out, string(v.MaxTimeTraceID))
	return out, nil
}

// DecodeStatementStatsValue decodes a statement_stats (0x07) value.
func DecodeStatementStatsValue(value []byte) (StatementStatsValue, error) {
	r := keyenc.NewFieldReader(value, "a statement_stats row")
	flags := r.Flags(stmtKnownFlags)
	if r.Err() != nil {
		return StatementStatsValue{}, r.Err()
	}
	hasStmt := flags&stmtFlagHasStatement != 0
	truncated := flags&stmtFlagTruncated != 0
	if !hasStmt && truncated {
		return StatementStatsValue{}, fmt.Errorf("decode the value of a statement_stats row: truncated is set without statement")
	}
	nums := r.Fixed(12 * 8)
	n := func(i int) uint64 { return binary.BigEndian.Uint64(nums[8*i:]) }
	v := StatementStatsValue{
		StatementTruncated:   truncated,
		ExecutionCount:       n(0),
		TotalTimeUs:          n(1),
		MaxTimeUs:            n(2),
		TotalMatchedCount:    n(3),
		TotalChangedCount:    n(4),
		RowErrorCount:        n(5),
		MaxValueBytes:        n(6),
		MaxMemoryBytes:       n(7),
		MaxScanBytes:         n(8),
		MaxPageOrderKeyBytes: n(9),
		MaxWriteBytes:        n(10),
		MaxReadRecordBytes:   n(11),
	}
	if hasStmt {
		stmt := r.Field()
		if r.Err() == nil {
			if len(stmt) > StatementStatsMaxStatementBytes {
				return StatementStatsValue{}, fmt.Errorf("decode the value of a statement_stats row: statement has %d bytes, over limit %d", len(stmt), StatementStatsMaxStatementBytes)
			}
			if !utf8.ValidString(stmt) {
				return StatementStatsValue{}, fmt.Errorf("decode the value of a statement_stats row: statement is not valid UTF-8")
			}
			v.Statement = opt.Some(stmt)
		}
	}
	v.MaxTimeTraceID = ids.TraceID(r.Field())
	if err := r.End(); err != nil {
		return StatementStatsValue{}, err
	}
	return v, nil
}

// TenantStatsRow is the closed set of tenant_stats (0x25) row keys:
// TenantStatsTenantRow, TenantStatsTenantlessRow, or TenantStatsOtherRow.
//
//sumtype:decl
type TenantStatsRow interface {
	tenantStatsRow()
}

// TenantStatsTenantRow identifies a per-tenant row for one period.
type TenantStatsTenantRow struct {
	Tenant      Tenant
	PeriodStart ids.StatsPeriodStart
}

// TenantStatsTenantlessRow identifies the tenantless (Global Shard) row for
// one period (tenant_type = NULL, tenant = NULL, is_other = FALSE).
type TenantStatsTenantlessRow struct {
	PeriodStart ids.StatsPeriodStart
}

// TenantStatsOtherRow identifies the per-shard overflow ("other") row for one
// period (tenant_type = NULL, tenant = NULL, is_other = TRUE).
type TenantStatsOtherRow struct {
	PeriodStart ids.StatsPeriodStart
}

func (TenantStatsTenantRow) tenantStatsRow()     {}
func (TenantStatsTenantlessRow) tenantStatsRow() {}
func (TenantStatsOtherRow) tenantStatsRow()      {}

// EncodeTenantStatsRowKey encodes row into a tenant_stats (0x25) key using the
// generated TenantStatsPrefix codec.
func EncodeTenantStatsRowKey(row TenantStatsRow) ([]byte, error) {
	if row == nil {
		return nil, fmt.Errorf("encode a tenant_stats key: row is nil")
	}
	var tn Tenant
	var mark byte
	var period ids.StatsPeriodStart
	switch r := row.(type) {
	case TenantStatsTenantRow:
		if !r.Tenant.HasTenant() {
			return nil, fmt.Errorf("encode a tenant_stats key: tenant row has no tenant")
		}
		tn, mark, period = r.Tenant, tenantStatsRowMark, r.PeriodStart
	case TenantStatsTenantlessRow:
		tn, mark, period = NoTenant(), tenantStatsRowMark, r.PeriodStart
	case TenantStatsOtherRow:
		tn, mark, period = NoTenant(), tenantStatsOtherMark, r.PeriodStart
	default:
		return nil, fmt.Errorf("encode a tenant_stats key: unexpected row type %T", row)
	}
	if !period.IsAligned() {
		return nil, fmt.Errorf("encode a tenant_stats key: period start %d is not aligned to %d microseconds", period, ids.StatsPeriodMicros)
	}
	prefix, err := TenantStatsPrefix(tn)
	if err != nil {
		return nil, err
	}
	return keyenc.AppendInt64Of(append(prefix, mark), period), nil
}

// DecodeTenantStatsRowKey decodes a tenant_stats (0x25) row key. It rejects
// the shard-local minimum visible period cutoff key.
func DecodeTenantStatsRowKey(key []byte) (TenantStatsRow, error) {
	tn, rest, err := DecodeTenantStatsPrefix(key)
	if err != nil {
		return nil, err
	}
	if len(rest) == 0 {
		return nil, fmt.Errorf("decode a tenant_stats key: key ends before mark")
	}
	mark := rest[0]
	if len(rest)-1 != 8 {
		return nil, fmt.Errorf("decode a tenant_stats key: key has %d bytes after mark %#02x, want 8", len(rest)-1, mark)
	}
	pRaw, _, err := keyenc.DecodeInt64(rest[1:])
	if err != nil {
		return nil, fmt.Errorf("decode a tenant_stats key: %w", err)
	}
	period := ids.StatsPeriodStart(pRaw)
	if !period.IsAligned() {
		return nil, fmt.Errorf("decode a tenant_stats key: period start %d is not aligned to %d microseconds", period, ids.StatsPeriodMicros)
	}
	switch mark {
	case tenantStatsRowMark:
		if tn.HasTenant() {
			return TenantStatsTenantRow{Tenant: tn, PeriodStart: period}, nil
		}
		return TenantStatsTenantlessRow{PeriodStart: period}, nil
	case tenantStatsOtherMark:
		if tn.HasTenant() {
			return nil, fmt.Errorf("decode a tenant_stats key: other row cannot carry a tenant")
		}
		return TenantStatsOtherRow{PeriodStart: period}, nil
	default:
		return nil, fmt.Errorf("decode a tenant_stats key: unexpected mark %#02x", mark)
	}
}

// TenantStatsMinVisiblePeriodKey returns the shard-local metadata key holding
// the minimum visible period cutoff for tenant_stats (0x25).
func TenantStatsMinVisiblePeriodKey() []byte {
	key := keys.TenantStats.Tag()
	return append(key, keyenc.NoTenantMarker[0], keyenc.NoTenantMarker[1], tenantStatsMinVisibleMark)
}

// DecodeTenantStatsMinVisiblePeriodKey verifies that key is the tenant_stats
// minimum visible period cutoff key.
func DecodeTenantStatsMinVisiblePeriodKey(key []byte) error {
	tn, rest, err := DecodeTenantStatsPrefix(key)
	if err != nil {
		return err
	}
	if tn.HasTenant() {
		return fmt.Errorf("decode tenant_stats minVisiblePeriod key: key carries a tenant")
	}
	if len(rest) != 1 || rest[0] != tenantStatsMinVisibleMark {
		return fmt.Errorf("decode tenant_stats minVisiblePeriod key: key does not match cutoff mark")
	}
	return nil
}

// TenantStatsValue holds the 10 aggregated metrics of a tenant_stats (0x25)
// row.
type TenantStatsValue struct {
	QueryCount          uint64
	TxCommitCount       uint64
	TxAbortCount        uint64
	TxConflictCount     uint64
	ExecutionTimeUs     uint64
	ScanBytes           uint64
	WriteBytes          uint64
	EmittedEventCount   uint64
	DeliveredEventCount uint64
	SettledEventCount   uint64
}

// EncodeTenantStatsValue encodes v as 80 big-endian bytes.
func EncodeTenantStatsValue(v TenantStatsValue) []byte {
	out := make([]byte, 0, tenantStatsValueSize)
	for _, n := range []uint64{
		v.QueryCount, v.TxCommitCount, v.TxAbortCount, v.TxConflictCount,
		v.ExecutionTimeUs, v.ScanBytes, v.WriteBytes,
		v.EmittedEventCount, v.DeliveredEventCount, v.SettledEventCount,
	} {
		out = binary.BigEndian.AppendUint64(out, n)
	}
	return out
}

// DecodeTenantStatsValue decodes an 80-byte tenant_stats (0x25) value.
func DecodeTenantStatsValue(value []byte) (TenantStatsValue, error) {
	if len(value) != tenantStatsValueSize {
		return TenantStatsValue{}, fmt.Errorf("decode a tenant_stats value: value has %d bytes, want %d", len(value), tenantStatsValueSize)
	}
	n := func(i int) uint64 { return binary.BigEndian.Uint64(value[8*i:]) }
	return TenantStatsValue{
		QueryCount:          n(0),
		TxCommitCount:       n(1),
		TxAbortCount:        n(2),
		TxConflictCount:     n(3),
		ExecutionTimeUs:     n(4),
		ScanBytes:           n(5),
		WriteBytes:          n(6),
		EmittedEventCount:   n(7),
		DeliveredEventCount: n(8),
		SettledEventCount:   n(9),
	}, nil
}
