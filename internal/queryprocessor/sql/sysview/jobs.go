package sysview

import (
	"errors"
	"fmt"
	"uuid"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// readJobs reads system.jobs: one row per persisted job record (0x06) visible
// in the Query's mode. Mode 1 reads the target Tenant Shard; DDLJobSpec has no
// tenant so it returns false in Mode 1. Mode 2 reads Meta and Global shards
// (zero Tenant Shard fan-out) and includes DDLJobSpec rows. Mode 3 reads Meta,
// Global, and all Tenant Shards.
func readJobs(c *Context, yield func(row systemviews.JobsRow[types.Value]) error) error {
	if c.SystemJobsLookup == nil {
		return errors.New("system.jobs reads the job records of the shards for the query mode, and the read has no reader of them")
	}
	visit := func(key, value []byte) error {
		if err := c.Acct.Pass(len(key) + len(value)); err != nil {
			return err
		}
		rec, err := jobfmt.DecodeJobRecord(value)
		if err != nil {
			return err
		}
		match, err := jobMatchesMode(rec.Spec, c.Mode)
		if err != nil {
			return fmt.Errorf("job %s: %w", rec.ID, err)
		}
		if !match {
			return nil
		}
		row, err := projectJobRow(rec)
		if err != nil {
			return err
		}
		return yield(row)
	}
	lower, upper := keys.Job.Tag(), keys.Job.End()
	return c.SystemJobsLookup(c.Mode, lower, upper, func(_ ids.ShardID, key, value []byte) error {
		return visit(key, value)
	})
}

func jobMatchesMode(spec jobfmt.JobSpec, mode catalog.QueryMode) (bool, error) {
	switch spec.(type) {
	case jobfmt.DDLJobSpec:
		return mode == catalog.ModeNoTenant || mode == catalog.ModeCrossTenant, nil
	case nil:
		return false, errors.New("nil job spec")
	default:
		return false, fmt.Errorf("unsupported job spec %T", spec)
	}
}

func projectJobRow(rec jobfmt.JobRecord) (systemviews.JobsRow[types.Value], error) {
	if rec.Spec == nil {
		return systemviews.JobsRow[types.Value]{}, fmt.Errorf("job %s has nil spec", rec.ID)
	}
	startedAt, ok := timeval.TimestampFromMicros(int64(rec.StartedAt))
	if !ok {
		return systemviews.JobsRow[types.Value]{}, fmt.Errorf("job %s started_at %d microseconds is outside TIMESTAMP range", rec.ID, rec.StartedAt)
	}
	finishedAt := types.Null()
	errVal := types.Null()
	errReason := types.Null()
	switch st := rec.Status.(type) {
	case jobfmt.StatusRunning, jobfmt.StatusPaused:
	case jobfmt.StatusSucceeded:
		ts, ok := timeval.TimestampFromMicros(int64(st.FinishedAt))
		if !ok {
			return systemviews.JobsRow[types.Value]{}, fmt.Errorf("job %s finished_at %d microseconds is outside TIMESTAMP range", rec.ID, st.FinishedAt)
		}
		finishedAt = types.TimestampValue(ts)
	case jobfmt.StatusKilled:
		ts, ok := timeval.TimestampFromMicros(int64(st.FinishedAt))
		if !ok {
			return systemviews.JobsRow[types.Value]{}, fmt.Errorf("job %s finished_at %d microseconds is outside TIMESTAMP range", rec.ID, st.FinishedAt)
		}
		finishedAt = types.TimestampValue(ts)
	case jobfmt.StatusFailed:
		if fin, hasFin := st.FinishedAt.Get(); hasFin {
			ts, ok := timeval.TimestampFromMicros(int64(fin))
			if !ok {
				return systemviews.JobsRow[types.Value]{}, fmt.Errorf("job %s finished_at %d microseconds is outside TIMESTAMP range", rec.ID, fin)
			}
			finishedAt = types.TimestampValue(ts)
		}
		errVal = types.StringValue(st.Failure.Message)
		if rs := st.Failure.Reason.Reason(); rs != "" {
			errReason = types.StringValue(rs)
		}
	case nil:
		return systemviews.JobsRow[types.Value]{}, fmt.Errorf("job %s has nil status", rec.ID)
	default:
		return systemviews.JobsRow[types.Value]{}, fmt.Errorf("job %s has unsupported status %T", rec.ID, rec.Status)
	}

	roleNames := make([]types.Value, len(rec.Owner.Roles))
	for i, r := range rec.Owner.Roles {
		roleNames[i] = types.StringValue(r.Name)
	}
	tokenName := types.Null()
	tokenIssuerName := types.Null()
	subject := types.Null()
	switch cred := rec.Owner.Credential.(type) {
	case jobfmt.NoCredential:
	case jobfmt.TokenCredential:
		tokenName = types.StringValue(cred.Name)
	case jobfmt.JWTCredential:
		tokenIssuerName = types.StringValue(cred.IssuerName)
		subject = types.StringValue(cred.Subject)
	case nil:
		return systemviews.JobsRow[types.Value]{}, fmt.Errorf("job %s has nil credential", rec.ID)
	default:
		return systemviews.JobsRow[types.Value]{}, fmt.Errorf("job %s has unsupported credential %T", rec.ID, rec.Owner.Credential)
	}

	return systemviews.JobsRow[types.Value]{
		Id:               types.UUIDValue(uuid.UUID(rec.ID.Bytes())),
		Kind:             types.StringValue(rec.Spec.Kind().String()),
		ObjectType:       types.StringValue("TABLE"),
		TenantType:       types.Null(),
		Tenant:           types.Null(),
		Statement:        types.StringValue(rec.Statement),
		State:            types.StringValue(rec.State().String()),
		ProcessedRows:    types.Uint64Value(rec.ProcessedRows),
		StartedAt:        types.TimestampValue(startedAt),
		FinishedAt:       finishedAt,
		Error:            errVal,
		ErrorReason:      errReason,
		RoleNames:        types.ArrayValue(roleNames),
		TokenName:        tokenName,
		TokenIssuerName:  tokenIssuerName,
		Subject:          subject,
		FailedTenantType: types.Null(),
		FailedTenant:     types.Null(),
	}, nil
}
