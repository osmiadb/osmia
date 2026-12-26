package sysview

import (
	"errors"
	"fmt"
	"slices"
	"uuid"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// readJobs reads system.jobs: one row per persisted job record across 0x06,
// active_dml_job (0x2a), and tenant_job (0x28) visible in the Query's mode.
// Mode 1 reads only the target tenant's spans on its Tenant Shard; Mode 2
// reads Meta and Global (zero Tenant Shard fan-out); Mode 3 reads Meta, Global,
// and all Tenant Shards. Each shard is read from a single snapshot so a job
// transitioning from 0x2a to 0x28 never appears twice, and 0x2b(0x03) statement
// / 0x2b(0x02) cursor point reads stay on the owning shard snapshot.
func readJobs(c *Context, yield func(row systemviews.JobsRow[types.Value]) error) error {
	if c.SystemJobsLookup == nil {
		return errors.New("system.jobs reads the job records of the shards for the query mode, and the read has no reader of them")
	}
	var typeNames map[ids.TenantTypeID]dberr.Ident
	lookupTypeName := func(ref jobfmt.JobTenantRef) (string, error) {
		if typeNames == nil && c.Look != nil {
			var err error
			typeNames, err = catalog.Scan(c.Look).TenantTypeNames()
			if err != nil {
				return "", err
			}
		}
		if ident, ok := typeNames[ref.TypeID]; ok {
			return ident.String(), nil
		}
		if name, ok := ref.TypeName.Get(); ok {
			return name, nil
		}
		if c.Look == nil {
			return "", errors.New("system.jobs cannot resolve tenant type name without a catalog scan")
		}
		return "", fmt.Errorf("system.jobs found unknown tenant type ID %d", ref.TypeID)
	}

	scope, err := jobScopeForMode(c.Mode, c.Tenant)
	if err != nil {
		return err
	}
	activeSpan, err := keyspace.ActiveDmlJobSpan(scope)
	if err != nil {
		return err
	}
	var termSpan keyspace.Span
	if c.Mode == catalog.ModeTenant || c.Mode == catalog.ModeCrossTenant {
		termSpan, err = keyspace.TenantJobSpan(scope)
		if err != nil {
			return err
		}
	}

	return c.SystemJobsLookup(c.Mode, func(_ ids.ShardID, scan catalog.Scan) error {
		visit := func(active bool, key, value []byte) error {
			if err := c.Acct.Pass(len(key) + len(value)); err != nil {
				return err
			}
			rec, err := jobfmt.DecodeJobRecord(value)
			if err != nil {
				return err
			}
			match, err := jobMatchesMode(rec.Spec, c.Mode, c.Tenant)
			if err != nil {
				return fmt.Errorf("job %s: %w", rec.ID, err)
			}
			if !match {
				return nil
			}
			stmtText := rec.Statement
			processed := rec.ProcessedRows
			if dml, isDML := rec.Spec.(jobfmt.DMLJobSpec); isDML {
				kt := keyspace.NoTenant()
				if sc, isSingle := dml.Scope.(jobfmt.DMLSingleTenant); isSingle {
					kt = keyspace.ForTenant(sc.Tenant.TypeID, sc.Tenant.ID)
				}
				stmtKey, kerr := keyspace.JobStatementKey(kt, rec.ID)
				if kerr != nil {
					return kerr
				}
				stmtVal, foundStmt, serr := lookupJobDataKey(c, scan, stmtKey)
				if serr != nil {
					return serr
				}
				if foundStmt {
					js, derr := jobfmt.DecodeJobStatement(stmtVal)
					if derr != nil {
						return fmt.Errorf("job %s statement: %w", rec.ID, derr)
					}
					stmtText = js.Statement
				}
				if active {
					curKey, ckerr := keyspace.JobRowCursorKey(kt, rec.ID)
					if ckerr != nil {
						return ckerr
					}
					curVal, foundCur, cerr := lookupJobDataKey(c, scan, curKey)
					if cerr != nil {
						return cerr
					}
					if foundCur {
						cur, derr := jobfmt.DecodeJobRowCursor(curVal)
						if derr != nil {
							return fmt.Errorf("job %s cursor: %w", rec.ID, derr)
						}
						processed = cur.ProcessedRows
					}
				}
			}
			row, err := projectJobRow(rec, stmtText, processed, lookupTypeName)
			if err != nil {
				return err
			}
			return yield(row)
		}

		if c.Mode == catalog.ModeNoTenant || c.Mode == catalog.ModeCrossTenant {
			if err := scan(keys.Job.Tag(), keys.Job.End(), func(key, value []byte) error {
				return visit(false, key, value)
			}); err != nil {
				return err
			}
		}
		if err := scan(activeSpan.Start, activeSpan.End, func(key, value []byte) error {
			return visit(true, key, value)
		}); err != nil {
			return err
		}
		if c.Mode == catalog.ModeTenant || c.Mode == catalog.ModeCrossTenant {
			if err := scan(termSpan.Start, termSpan.End, func(key, value []byte) error {
				return visit(false, key, value)
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

func jobScopeForMode(mode catalog.QueryMode, tn tenant.Key) (keyspace.Scope, error) {
	switch mode {
	case catalog.ModeTenant:
		id, ok := tn.Get()
		if !ok {
			return keyspace.Scope{}, errors.New("system.jobs mode 1 requires a tenant")
		}
		return keyspace.ForTenant(tn.TypeID(), id).Scope(), nil
	case catalog.ModeNoTenant:
		return keyspace.NoTenant().Scope(), nil
	case catalog.ModeCrossTenant:
		return keyspace.AllTenants(), nil
	default:
		return keyspace.Scope{}, fmt.Errorf("unsupported query mode %d for system.jobs", mode)
	}
}

func lookupJobDataKey(c *Context, scan catalog.Scan, key []byte) ([]byte, bool, error) {
	upper := append(slices.Clone(key), 0x00)
	var (
		out   []byte
		found bool
	)
	err := scan(key, upper, func(gk, gv []byte) error {
		if !slices.Equal(gk, key) {
			return nil
		}
		if err := c.Acct.Pass(len(gk) + len(gv)); err != nil {
			return err
		}
		out = slices.Clone(gv)
		found = true
		return nil
	})
	return out, found, err
}

func jobMatchesMode(spec jobfmt.JobSpec, mode catalog.QueryMode, tn tenant.Key) (bool, error) {
	switch sp := spec.(type) {
	case jobfmt.DDLJobSpec:
		return mode == catalog.ModeNoTenant || mode == catalog.ModeCrossTenant, nil
	case jobfmt.DMLJobSpec:
		switch sc := sp.Scope.(type) {
		case jobfmt.DMLSingleTenant:
			if mode == catalog.ModeCrossTenant {
				return true, nil
			}
			if mode != catalog.ModeTenant {
				return false, nil
			}
			id, ok := tn.Get()
			return ok && sc.Tenant.TypeID == tn.TypeID() && sc.Tenant.ID == id, nil
		case jobfmt.DMLGlobal, jobfmt.DMLCrossTenant:
			return mode == catalog.ModeNoTenant || mode == catalog.ModeCrossTenant, nil
		case nil:
			return false, errors.New("nil DML job scope")
		default:
			return false, fmt.Errorf("unsupported DML job scope %T", sp.Scope)
		}
	case nil:
		return false, errors.New("nil job spec")
	default:
		return false, fmt.Errorf("unsupported job spec %T", spec)
	}
}

func projectJobRow(
	rec jobfmt.JobRecord,
	stmtText string,
	processedRows uint64,
	lookupTypeName func(jobfmt.JobTenantRef) (string, error),
) (systemviews.JobsRow[types.Value], error) {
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
	failedTenantType := types.Null()
	failedTenant := types.Null()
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
		if ft, hasFT := st.FailedTenant.Get(); hasFT {
			tnName, terr := lookupTypeName(ft)
			if terr != nil {
				return systemviews.JobsRow[types.Value]{}, terr
			}
			failedTenantType = types.StringValue(tnName)
			failedTenant = types.StringValue(ft.ID)
		}
	case nil:
		return systemviews.JobsRow[types.Value]{}, fmt.Errorf("job %s has nil status", rec.ID)
	default:
		return systemviews.JobsRow[types.Value]{}, fmt.Errorf("job %s has unsupported status %T", rec.ID, rec.Status)
	}

	tenantType := types.Null()
	tenantIDVal := types.Null()
	if dml, isDML := rec.Spec.(jobfmt.DMLJobSpec); isDML {
		if sc, isSingle := dml.Scope.(jobfmt.DMLSingleTenant); isSingle {
			tnName, terr := lookupTypeName(sc.Tenant)
			if terr != nil {
				return systemviews.JobsRow[types.Value]{}, terr
			}
			tenantType = types.StringValue(tnName)
			tenantIDVal = types.StringValue(sc.Tenant.ID)
		}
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
		TenantType:       tenantType,
		Tenant:           tenantIDVal,
		Statement:        types.StringValue(stmtText),
		State:            types.StringValue(rec.State().String()),
		ProcessedRows:    types.Uint64Value(processedRows),
		StartedAt:        types.TimestampValue(startedAt),
		FinishedAt:       finishedAt,
		Error:            errVal,
		ErrorReason:      errReason,
		RoleNames:        types.ArrayValue(roleNames),
		TokenName:        tokenName,
		TokenIssuerName:  tokenIssuerName,
		Subject:          subject,
		FailedTenantType: failedTenantType,
		FailedTenant:     failedTenant,
	}, nil
}
