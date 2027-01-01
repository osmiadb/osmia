package jobfmt

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/proto"
)

const (
	// MaxProgressBytes is the maximum encoded size of a JobProgress value.
	MaxProgressBytes = 64 << 10
	// MaxPrimaryKeyBytes is the maximum byte length of a cursor primary key.
	MaxPrimaryKeyBytes = 4096
	// MaxTenantIDBytes is the maximum byte length of a cursor tenant ID.
	MaxTenantIDBytes = 128
)

// ProgressCursor is the sealed set of progress positions stored in a
// job_progress key (0x27).
//
//sumtype:decl
type ProgressCursor interface {
	progressCursor()
}

// CursorNotStarted marks a progress record before any chunk commits.
type CursorNotStarted struct{}

func (CursorNotStarted) progressCursor() {}

// CursorAfterRow marks progress immediately after PrimaryKey on the Global
// Shard (TenantID absent), or marks a mid-tenant position on a Tenant Shard
// (TenantID present, PrimaryKey empty while the PK cursor lives in 0x2b
// subkey 0x02). A Tenant Shard CursorAfterRow with a non-empty PrimaryKey is
// accepted for decoding older-form progress records. tenant_type_id is
// encoded in the 0x27 key prefix.
//
//exhaustruct:enforce
type CursorAfterRow struct {
	TenantID   opt.Val[string]
	PrimaryKey []byte
}

func (CursorAfterRow) progressCursor() {}

// CursorAfterTenant marks progress immediately after completing TenantID.
//
//exhaustruct:enforce
type CursorAfterTenant struct {
	TenantID string
}

func (CursorAfterTenant) progressCursor() {}

// CursorBucketDone marks completion through virtual bucket ThroughBucket
// (0..keyspace.BucketCount-1).
//
//exhaustruct:enforce
type CursorBucketDone struct {
	ThroughBucket uint16
}

func (CursorBucketDone) progressCursor() {}

// JobProgress is the decoded value of a job_progress key (0x27).
//
//exhaustruct:enforce
type JobProgress struct {
	JobID         ids.JobID
	StopSeq       uint64
	ProcessedRows uint64
	Cursor        ProgressCursor
}

// EncodeJobProgress validates and deterministically encodes p as a
// proto/internal/v1.JobProgressRecord.
func EncodeJobProgress(p JobProgress) ([]byte, error) {
	if p.JobID.IsZero() {
		return nil, errors.New("encode job progress: job ID is zero")
	}
	idBytes := p.JobID.Bytes()
	msg := &internalv1.JobProgressRecord{
		JobId:         idBytes[:],
		StopSeq:       p.StopSeq,
		ProcessedRows: p.ProcessedRows,
	}
	switch c := p.Cursor.(type) {
	case CursorNotStarted:
		msg.Cursor = &internalv1.JobProgressRecord_NotStarted{
			NotStarted: &internalv1.CursorNotStarted{},
		}
	case CursorAfterRow:
		tenantID, hasTenant := c.TenantID.Get()
		if !hasTenant && len(c.PrimaryKey) == 0 {
			return nil, errors.New("encode job progress: primary key is empty")
		}
		if len(c.PrimaryKey) > MaxPrimaryKeyBytes {
			return nil, fmt.Errorf("encode job progress: primary key has %d bytes, exceeding limit %d", len(c.PrimaryKey), MaxPrimaryKeyBytes)
		}
		afterRow := &internalv1.CursorAfterRow{
			PrimaryKey: bytes.Clone(c.PrimaryKey),
		}
		if hasTenant {
			if err := validateTenantID(tenantID); err != nil {
				return nil, fmt.Errorf("encode job progress: %w", err)
			}
			afterRow.TenantId = new(tenantID)
		}
		msg.Cursor = &internalv1.JobProgressRecord_AfterRow{AfterRow: afterRow}
	case CursorAfterTenant:
		if err := validateTenantID(c.TenantID); err != nil {
			return nil, fmt.Errorf("encode job progress: %w", err)
		}
		msg.Cursor = &internalv1.JobProgressRecord_AfterTenant{
			AfterTenant: &internalv1.CursorAfterTenant{TenantId: c.TenantID},
		}
	case CursorBucketDone:
		if c.ThroughBucket >= keyspace.BucketCount {
			return nil, fmt.Errorf("encode job progress: through_bucket %d is outside 0..%d", c.ThroughBucket, keyspace.BucketCount-1)
		}
		msg.Cursor = &internalv1.JobProgressRecord_BucketDone{
			BucketDone: &internalv1.CursorBucketDone{ThroughBucket: uint32(c.ThroughBucket)},
		}
	case nil:
		return nil, errors.New("encode job progress: cursor is nil")
	default:
		return nil, fmt.Errorf("encode job progress: unsupported cursor %T", p.Cursor)
	}

	b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("encode job progress: %w", err)
	}
	if len(b) > MaxProgressBytes {
		return nil, fmt.Errorf("encode job progress: %d bytes exceeds limit %d", len(b), MaxProgressBytes)
	}
	return b, nil
}

// DecodeJobProgress validates the upfront byte limit, unmarshals data with
// DiscardUnknown, and validates every field of the resulting JobProgress.
func DecodeJobProgress(data []byte) (JobProgress, error) {
	if len(data) > MaxProgressBytes {
		return JobProgress{}, fmt.Errorf("decode job progress: %d bytes exceeds limit %d", len(data), MaxProgressBytes)
	}
	var msg internalv1.JobProgressRecord
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return JobProgress{}, fmt.Errorf("decode job progress: %w", err)
	}
	jobID, err := ids.JobIDFromBytes(msg.GetJobId())
	if err != nil {
		return JobProgress{}, fmt.Errorf("decode job progress: %w", err)
	}

	var cur ProgressCursor
	switch c := msg.GetCursor().(type) {
	case *internalv1.JobProgressRecord_NotStarted:
		if c.NotStarted == nil {
			return JobProgress{}, errors.New("decode job progress: not_started cursor is nil")
		}
		cur = CursorNotStarted{}
	case *internalv1.JobProgressRecord_AfterRow:
		if c.AfterRow == nil {
			return JobProgress{}, errors.New("decode job progress: after_row cursor is nil")
		}
		pk := c.AfterRow.GetPrimaryKey()
		if c.AfterRow.TenantId == nil && len(pk) == 0 {
			return JobProgress{}, errors.New("decode job progress: primary key is empty")
		}
		if len(pk) > MaxPrimaryKeyBytes {
			return JobProgress{}, fmt.Errorf("decode job progress: primary key has %d bytes, exceeding limit %d", len(pk), MaxPrimaryKeyBytes)
		}
		var tenantID opt.Val[string]
		if c.AfterRow.TenantId != nil {
			if err := validateTenantID(*c.AfterRow.TenantId); err != nil {
				return JobProgress{}, fmt.Errorf("decode job progress: %w", err)
			}
			tenantID = opt.Some(*c.AfterRow.TenantId)
		}
		cur = CursorAfterRow{TenantID: tenantID, PrimaryKey: bytes.Clone(pk)}
	case *internalv1.JobProgressRecord_AfterTenant:
		if c.AfterTenant == nil {
			return JobProgress{}, errors.New("decode job progress: after_tenant cursor is nil")
		}
		if err := validateTenantID(c.AfterTenant.GetTenantId()); err != nil {
			return JobProgress{}, fmt.Errorf("decode job progress: %w", err)
		}
		cur = CursorAfterTenant{TenantID: c.AfterTenant.GetTenantId()}
	case *internalv1.JobProgressRecord_BucketDone:
		if c.BucketDone == nil {
			return JobProgress{}, errors.New("decode job progress: bucket_done cursor is nil")
		}
		tb := c.BucketDone.GetThroughBucket()
		if tb >= keyspace.BucketCount {
			return JobProgress{}, fmt.Errorf("decode job progress: through_bucket %d is outside 0..%d", tb, keyspace.BucketCount-1)
		}
		cur = CursorBucketDone{ThroughBucket: uint16(tb)}
	case nil:
		return JobProgress{}, errors.New("decode job progress: cursor is missing")
	default:
		return JobProgress{}, fmt.Errorf("decode job progress: unsupported cursor %T", c)
	}

	return JobProgress{
		JobID:         jobID,
		StopSeq:       msg.GetStopSeq(),
		ProcessedRows: msg.GetProcessedRows(),
		Cursor:        cur,
	}, nil
}

func validateTenantID(id string) error {
	if len(id) == 0 || len(id) > MaxTenantIDBytes {
		return fmt.Errorf("tenant ID length %d is outside 1..%d", len(id), MaxTenantIDBytes)
	}
	for i := range len(id) {
		if !isTenantIDByte(id[i]) {
			return errors.New("tenant ID contains invalid byte")
		}
	}
	return nil
}

func isTenantIDByte(c byte) bool {
	return ('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z') || ('0' <= c && c <= '9') ||
		c == '.' || c == '_' || c == ':' || c == '-'
}
