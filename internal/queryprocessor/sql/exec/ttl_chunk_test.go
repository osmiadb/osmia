package exec

import (
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
)

func TestTTLSkipReasonOf(t *testing.T) {
	kept := []struct {
		err  error
		want metrics.TableTTLSkipReason
	}{
		{dberr.New(reasons.ValueOutOfRange, "out of range"), metrics.TableTTLSkipValueOutOfRange},
		{dberr.New(reasons.NotNullViolation, "not null"), metrics.TableTTLSkipNotNullViolation},
		{dberr.New(reasons.SizeLimitExceeded, "too big"), metrics.TableTTLSkipSizeLimit},
		{dberr.New(reasons.SizeLimitExceeded, "computed value too big", dberr.Field(reasons.MetadataLimit, "computed_value")), metrics.TableTTLSkipSizeLimit},
		{dberr.New(reasons.DivisionByZero, "div by zero"), metrics.TableTTLSkipDivisionByZero},
		{dberr.New(reasons.InvalidValue, "invalid"), metrics.TableTTLSkipInvalidValue},
	}
	for _, tc := range kept {
		got, ok := TTLSkipReasonOf(tc.err)
		if !ok || got != tc.want {
			t.Errorf("TTLSkipReasonOf(%v) = (%q, %t), want (%q, true)", tc.err, got, ok, tc.want)
		}
	}

	removed := []struct {
		name string
		err  error
	}{
		{"check_violation", dberr.New(reasons.CheckViolation, "check")},
		{"unique_violation", dberr.New(reasons.UniqueViolation, "unique")},
		{"buffer_full", dberr.New(reasons.BufferFull, "buffer")},
		{"tenant_quota_exceeded", dberr.New(reasons.TenantQuotaExceeded, "quota")},
		{"dependents_exist", dberr.New(reasons.DependentsExist, "dependents")},
		{"shared_data_size", dberr.New(reasons.SizeLimitExceeded, "shared size", dberr.Field(reasons.MetadataLimit, "shared_data_size"))},
		{"statement_memory", dberr.New(reasons.SizeLimitExceeded, "oom", dberr.Field(reasons.MetadataLimit, "statement_memory"))},
	}
	for _, tc := range removed {
		got, ok := TTLSkipReasonOf(tc.err)
		if ok || got != "" {
			t.Errorf("TTLSkipReasonOf(%s) = (%q, %t), want (\"\", false)", tc.name, got, ok)
		}
	}
}
