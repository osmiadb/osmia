package keyspace

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

const (
	jobDataPayloadSubkey   byte = 0x01
	jobDataCursorSubkey    byte = 0x02
	jobDataStatementSubkey byte = 0x03

	// TableJobLeaseValueSize is the fixed byte length of a table_job_lease
	// (0x29) value: an 8-byte big-endian ids.LeaseEpoch.
	TableJobLeaseValueSize = 8
)

// JobPayloadKey returns the job_data (0x2b) key for the immutable execution
// payload (subkey 0x01) of job id in tenant scope.
func JobPayloadKey(tenant Tenant, id ids.JobID) ([]byte, error) {
	return encodeJobDataKey(tenant, jobDataPayloadSubkey, id, "payload")
}

// DecodeJobPayloadKey decodes a job_data (0x2b) execution payload key (subkey
// 0x01).
func DecodeJobPayloadKey(key []byte) (Tenant, ids.JobID, error) {
	return decodeJobDataKey(key, jobDataPayloadSubkey, "payload")
}

// JobRowCursorKey returns the job_data (0x2b) key for the hot row cursor
// (subkey 0x02) of job id in tenant scope.
func JobRowCursorKey(tenant Tenant, id ids.JobID) ([]byte, error) {
	return encodeJobDataKey(tenant, jobDataCursorSubkey, id, "row cursor")
}

// DecodeJobRowCursorKey decodes a job_data (0x2b) row cursor key (subkey
// 0x02).
func DecodeJobRowCursorKey(key []byte) (Tenant, ids.JobID, error) {
	return decodeJobDataKey(key, jobDataCursorSubkey, "row cursor")
}

// JobStatementKey returns the job_data (0x2b) key for the normalized SQL
// statement (subkey 0x03) of job id in tenant scope.
func JobStatementKey(tenant Tenant, id ids.JobID) ([]byte, error) {
	return encodeJobDataKey(tenant, jobDataStatementSubkey, id, "statement")
}

// DecodeJobStatementKey decodes a job_data (0x2b) normalized statement key
// (subkey 0x03).
func DecodeJobStatementKey(key []byte) (Tenant, ids.JobID, error) {
	return decodeJobDataKey(key, jobDataStatementSubkey, "statement")
}

func encodeJobDataKey(tenant Tenant, subkey byte, id ids.JobID, what string) ([]byte, error) {
	if id.IsZero() {
		return nil, fmt.Errorf("encode job_data %s key: job ID is zero", what)
	}
	prefix, err := JobDataPrefix(tenant)
	if err != nil {
		return nil, fmt.Errorf("encode job_data %s key: %w", what, err)
	}
	key := append(prefix, subkey)
	return keyenc.AppendBytes16(key, id.Bytes()), nil
}

func decodeJobDataKey(key []byte, wantSubkey byte, what string) (Tenant, ids.JobID, error) {
	tn, rest, err := DecodeJobDataPrefix(key)
	if err != nil {
		return Tenant{}, ids.JobID{}, fmt.Errorf("decode job_data %s key: %w", what, err)
	}
	if len(rest) == 0 {
		return Tenant{}, ids.JobID{}, fmt.Errorf("decode job_data %s key: missing subkey", what)
	}
	if rest[0] != wantSubkey {
		return Tenant{}, ids.JobID{}, fmt.Errorf("decode job_data %s key: subkey is %#02x, want %#02x", what, rest[0], wantSubkey)
	}
	raw16, tail, err := keyenc.DecodeBytes16(rest[1:])
	if err != nil {
		return Tenant{}, ids.JobID{}, fmt.Errorf("decode job_data %s key: %w", what, err)
	}
	if len(tail) != 0 {
		return Tenant{}, ids.JobID{}, fmt.Errorf("decode job_data %s key: %d trailing bytes after job ID", what, len(tail))
	}
	id, err := ids.JobIDFromBytes(raw16[:])
	if err != nil {
		return Tenant{}, ids.JobID{}, fmt.Errorf("decode job_data %s key: %w", what, err)
	}
	return tn, id, nil
}

// DecodeTenantJobPrefix reads the tag and tenant prefix of a tenant_job (0x28)
// key or span bound.
func DecodeTenantJobPrefix(key []byte) (Tenant, []byte, error) {
	return decodeTenantPrefix(key, keys.TenantJob)
}

// DecodeActiveDmlJobPrefix reads the tag and tenant prefix of an
// active_dml_job (0x2a) key or span bound.
func DecodeActiveDmlJobPrefix(key []byte) (Tenant, []byte, error) {
	return decodeTenantPrefix(key, keys.ActiveDmlJob)
}

func decodeTenantPrefix(key []byte, kind keys.Kind) (Tenant, []byte, error) {
	rest, err := keyenc.CutTag(key, kind)
	if err != nil {
		return Tenant{}, nil, err
	}
	tn, rest, err := keyenc.DecodeTenant(rest)
	if err != nil {
		return Tenant{}, nil, fmt.Errorf("decode a %s prefix: %w", kind.Name(), err)
	}
	return tn, rest, nil
}

// EncodeTableJobLeaseEpoch encodes a non-zero ids.LeaseEpoch as an 8-byte
// big-endian value for a table_job_lease (0x29) key.
func EncodeTableJobLeaseEpoch(epoch ids.LeaseEpoch) ([]byte, error) {
	if epoch == 0 {
		return nil, errors.New("encode table_job_lease value: lease epoch is zero")
	}
	return binary.BigEndian.AppendUint64(make([]byte, 0, TableJobLeaseValueSize), uint64(epoch)), nil
}

// DecodeTableJobLeaseEpoch decodes a non-zero ids.LeaseEpoch from an 8-byte
// big-endian table_job_lease (0x29) value.
func DecodeTableJobLeaseEpoch(value []byte) (ids.LeaseEpoch, error) {
	if len(value) != TableJobLeaseValueSize {
		return 0, fmt.Errorf("decode table_job_lease value: got %d bytes, want %d", len(value), TableJobLeaseValueSize)
	}
	epoch := ids.LeaseEpoch(binary.BigEndian.Uint64(value))
	if epoch == 0 {
		return 0, errors.New("decode table_job_lease value: lease epoch is zero")
	}
	return epoch, nil
}
