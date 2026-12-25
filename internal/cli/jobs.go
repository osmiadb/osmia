package cli

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
)

const (
	jobsName     = "osmia jobs"
	jobsWaitName = "osmia jobs wait"

	jobsPollInitial = 50 * time.Millisecond
	jobsPollMax     = time.Second

	listJobsSQL = "SELECT id, kind, object_type, tenant_type, tenant, statement, state, processed_rows, started_at, finished_at, error, error_reason, role_names, token_name, token_issuer_name, subject FROM system.jobs ORDER BY started_at, id"
	waitJobSQL  = "SELECT id, kind, object_type, tenant_type, tenant, statement, state, processed_rows, started_at, finished_at, error, error_reason, role_names, token_name, token_issuer_name, subject FROM system.jobs WHERE id = $id"
)

// jobListScope is the sealed set of scoping modes accepted by osmia jobs.
type jobListScope interface {
	isJobListScope()
	queryRequest(sql string, params map[string]*osmiav1.Value, tag string) *osmiav1.QueryRequest
}

// jobWaitScope restricts osmia jobs wait to single-tenant or non-tenant scope;
// cross-tenant queries are excluded at compile time.
type jobWaitScope interface {
	jobListScope
	isJobWaitScope()
}

type jobScopeTenant struct {
	tenant     *osmiav1.TenantKey
	fenceToken string
}

func (jobScopeTenant) isJobListScope() {}
func (jobScopeTenant) isJobWaitScope() {}

func (s jobScopeTenant) queryRequest(sql string, params map[string]*osmiav1.Value, tag string) *osmiav1.QueryRequest {
	return &osmiav1.QueryRequest{
		Sql:        sql,
		Params:     params,
		Tenant:     s.tenant,
		FenceToken: s.fenceToken,
		Tag:        tag,
	}
}

type jobScopeNoTenant struct{}

func (jobScopeNoTenant) isJobListScope() {}
func (jobScopeNoTenant) isJobWaitScope() {}

func (jobScopeNoTenant) queryRequest(sql string, params map[string]*osmiav1.Value, tag string) *osmiav1.QueryRequest {
	return &osmiav1.QueryRequest{
		Sql:    sql,
		Params: params,
		Tag:    tag,
	}
}

type jobScopeCrossTenant struct{}

func (jobScopeCrossTenant) isJobListScope() {}

func (jobScopeCrossTenant) queryRequest(sql string, params map[string]*osmiav1.Value, tag string) *osmiav1.QueryRequest {
	return &osmiav1.QueryRequest{
		Sql:    "CROSS TENANT " + sql,
		Params: params,
		Tag:    tag,
	}
}

type jobState uint8

const (
	jobStateRunning jobState = iota + 1
	jobStatePaused
	jobStateSucceeded
	jobStateFailed
	jobStateKilled
)

func parseJobState(s string) (jobState, error) {
	switch s {
	case "RUNNING":
		return jobStateRunning, nil
	case "PAUSED":
		return jobStatePaused, nil
	case "SUCCEEDED":
		return jobStateSucceeded, nil
	case "FAILED":
		return jobStateFailed, nil
	case "KILLED":
		return jobStateKilled, nil
	default:
		return 0, fmt.Errorf("unknown job state %q", s)
	}
}

func (s jobState) String() string {
	switch s {
	case jobStateRunning:
		return "RUNNING"
	case jobStatePaused:
		return "PAUSED"
	case jobStateSucceeded:
		return "SUCCEEDED"
	case jobStateFailed:
		return "FAILED"
	case jobStateKilled:
		return "KILLED"
	default:
		return ""
	}
}

type jobSnapshot struct {
	cols []*osmiav1.Column
	row  []*osmiav1.Value
}

type jobStatus struct {
	state         jobState
	processedRows uint64
	errReason     opt.Val[string]
	errMessage    opt.Val[string]
}

type jobProgressKey struct {
	state         jobState
	processedRows uint64
}

type jobProgressEvent struct {
	ID            string `json:"id"`
	State         string `json:"state"`
	ProcessedRows uint64 `json:"processed_rows"`
}

// runJobs lists jobs from system.jobs in tenant, non-tenant, or cross-tenant
// scope.
func runJobs(ctx context.Context, args []string, sys IO) clidefs.ExitCode {
	return runJobsWithTransport(ctx, args, sys, nil)
}

func runJobsWithTransport(ctx context.Context, args []string, sys IO, rt http.RoundTripper) clidefs.ExitCode {
	opts, scope, err := parseJobs(args, sys)
	if errors.Is(err, errHelp) {
		if werr := writeJobsHelp(sys.Stdout); werr != nil {
			return fail(sys, jobsName, werr)
		}
		return clidefs.ExitCode0
	}
	if err != nil {
		return fail(sys, jobsName, err)
	}
	db, closeIdle, err := newDatabaseClientWithTransport(opts, sys.ReadFile, rt)
	if err != nil {
		return fail(sys, jobsName, err)
	}
	defer closeIdle()

	out := newResultWriter(opts.format, sys.Stdout)
	req := scope.queryRequest(listJobsSQL, nil, opts.tagString())
	if err := queryJobs(ctx, db, req, out.columns, out.row); err != nil {
		return fail(sys, jobsName, err)
	}
	if err := out.end(); err != nil {
		return fail(sys, jobsName, err)
	}
	return clidefs.ExitCode0
}

// runJobsWait polls system.jobs for one job ID in tenant or non-tenant scope
// until it reaches a terminal state or is missing.
func runJobsWait(ctx context.Context, args []string, sys IO) clidefs.ExitCode {
	return runJobsWaitWithTransport(ctx, args, sys, nil)
}

func runJobsWaitWithTransport(ctx context.Context, args []string, sys IO, rt http.RoundTripper) clidefs.ExitCode {
	opts, scope, jobID, err := parseJobsWait(args, sys)
	if errors.Is(err, errHelp) {
		if werr := writeJobsWaitHelp(sys.Stdout); werr != nil {
			return fail(sys, jobsWaitName, werr)
		}
		return clidefs.ExitCode0
	}
	if err != nil {
		return fail(sys, jobsWaitName, err)
	}
	db, closeIdle, err := newDatabaseClientWithTransport(opts, sys.ReadFile, rt)
	if err != nil {
		return fail(sys, jobsWaitName, err)
	}
	defer closeIdle()

	if sys.NotifyInterrupt != nil {
		var stop context.CancelFunc
		ctx, stop = sys.NotifyInterrupt(ctx)
		defer stop()
	}
	query := func(qctx context.Context, req *osmiav1.QueryRequest) (jobSnapshot, bool, error) {
		return fetchOneJob(qctx, db, req, jobID)
	}
	if err := waitForJob(ctx, jobID, scope, opts.tagString(), opts.format, sys.Stdout, sys.Stderr, query); err != nil {
		return fail(sys, jobsWaitName, err)
	}
	return clidefs.ExitCode0
}

func parseJobs(args []string, sys IO) (remoteOptions, jobListScope, error) {
	var crossTenantRaw string
	var crossTenantSet bool
	own := []commandFlag{
		{name: "--cross-tenant", value: &crossTenantRaw, set: &crossTenantSet, boolean: true},
	}
	opts, _, err := parseRemote(clidefs.CommandJobs, args, own, sys.LookupEnv, sys.StdoutTerminal)
	if err != nil {
		return remoteOptions{}, nil, err
	}
	crossTenant := crossTenantSet && crossTenantRaw == "true"
	if crossTenant {
		if opts.tenant != nil {
			return remoteOptions{}, nil, usagef("--cross-tenant and --tenant cannot be used together")
		}
		if opts.fenceToken != "" {
			return remoteOptions{}, nil, usagef("--cross-tenant and --fence-token cannot be used together")
		}
		return opts, jobScopeCrossTenant{}, nil
	}
	scope, err := buildJobWaitScope(opts, clidefs.CommandJobs.Name())
	if err != nil {
		return remoteOptions{}, nil, err
	}
	return opts, scope, nil
}

func parseJobsWait(args []string, sys IO) (remoteOptions, jobWaitScope, ids.JobID, error) {
	opts, positional, err := parseRemote(clidefs.CommandJobsWait, args, nil, sys.LookupEnv, sys.StdoutTerminal)
	if err != nil {
		return remoteOptions{}, nil, ids.JobID{}, err
	}
	scope, err := buildJobWaitScope(opts, clidefs.CommandJobsWait.Name())
	if err != nil {
		return remoteOptions{}, nil, ids.JobID{}, err
	}
	jobID, err := ids.ParseJobID(positional[0])
	if err != nil {
		return remoteOptions{}, nil, ids.JobID{}, usagef("the argument <id> is not a valid job UUID: %v", err)
	}
	return opts, scope, jobID, nil
}

func buildJobWaitScope(opts remoteOptions, cmdName string) (jobWaitScope, error) {
	if opts.tenant == nil {
		if opts.fenceToken != "" {
			return nil, usagef("--fence-token requires --tenant for osmia %s", cmdName)
		}
		return jobScopeNoTenant{}, nil
	}
	return jobScopeTenant{tenant: opts.tenant, fenceToken: opts.fenceToken}, nil
}

func queryJobs(
	ctx context.Context,
	db osmiav1connect.DatabaseServiceClient,
	req *osmiav1.QueryRequest,
	onCols func([]*osmiav1.Column) error,
	onRow func([]*osmiav1.Value) error,
) error {
	stream, err := db.Query(ctx, req)
	if err != nil {
		return rpcError("", err)
	}
	started := false
	for {
		resp, rerr := stream.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return errors.Join(rpcError("", rerr), stream.Close())
		}
		if !started && len(resp.GetColumns()) > 0 {
			started = true
			if err := onCols(resp.GetColumns()); err != nil {
				return errors.Join(err, stream.Close())
			}
		}
		for _, rw := range resp.GetRows() {
			if !started {
				return errors.Join(errors.New("the server returned a row of system.jobs without column definitions"), stream.Close())
			}
			if err := onRow(rw.GetValues()); err != nil {
				return errors.Join(err, stream.Close())
			}
		}
	}
	if err := stream.Close(); err != nil {
		return rpcError("", err)
	}
	if !started {
		return onCols(nil)
	}
	return nil
}

func fetchOneJob(
	ctx context.Context,
	db osmiav1connect.DatabaseServiceClient,
	req *osmiav1.QueryRequest,
	jobID ids.JobID,
) (jobSnapshot, bool, error) {
	var snap jobSnapshot
	found := false
	err := queryJobs(ctx, db, req,
		func(cols []*osmiav1.Column) error {
			snap.cols = cols
			return nil
		},
		func(row []*osmiav1.Value) error {
			if found {
				return fmt.Errorf("system.jobs returned more than one row for job %s", jobID)
			}
			found = true
			snap.row = row
			return nil
		},
	)
	if err != nil {
		return jobSnapshot{}, false, err
	}
	return snap, found, nil
}

func waitForJob(
	ctx context.Context,
	jobID ids.JobID,
	scope jobWaitScope,
	tag string,
	format string,
	stdout io.Writer,
	stderr io.Writer,
	query func(context.Context, *osmiav1.QueryRequest) (jobSnapshot, bool, error),
) error {
	params := map[string]*osmiav1.Value{
		"id": {Kind: &osmiav1.Value_UuidValue{UuidValue: jobID.String()}},
	}
	req := scope.queryRequest(waitJobSQL, params, tag)
	pollWait := jobsPollInitial
	var last opt.Val[jobProgressKey]

	for {
		snap, found, err := query(ctx, req)
		if err != nil {
			if cerr := ctx.Err(); cerr != nil {
				return fmt.Errorf("interrupted while waiting for job %s: %w", jobID, cerr)
			}
			return err
		}
		if !found {
			return fmt.Errorf("%s: job %s was not found", reasons.ObjectNotFound.Reason(), jobID)
		}
		st, err := extractJobStatus(snap.cols, snap.row)
		if err != nil {
			return err
		}
		switch st.state {
		case jobStateRunning, jobStatePaused:
			key := jobProgressKey{state: st.state, processedRows: st.processedRows}
			if prev, ok := last.Get(); !ok || prev != key {
				if err := writeJobProgress(stderr, format, jobID, st); err != nil {
					return err
				}
				last = opt.Some(key)
			}
			if err := waitPoll(ctx, pollWait); err != nil {
				return fmt.Errorf("interrupted while waiting for job %s: %w", jobID, err)
			}
			pollWait = min(pollWait*2, jobsPollMax)
		case jobStateSucceeded:
			return writeJobSnapshot(stdout, format, snap)
		case jobStateFailed:
			werr := writeJobSnapshot(stdout, format, snap)
			return errors.Join(failedJobError(jobID, st), werr)
		case jobStateKilled:
			werr := writeJobSnapshot(stdout, format, snap)
			return errors.Join(fmt.Errorf("job %s ended with state KILLED", jobID), werr)
		}
	}
}

func extractJobStatus(cols []*osmiav1.Column, row []*osmiav1.Value) (jobStatus, error) {
	if len(row) != len(cols) {
		return jobStatus{}, fmt.Errorf("system.jobs returned %d values for %d columns", len(row), len(cols))
	}
	stateIdx, err := requireColumn(cols, "state")
	if err != nil {
		return jobStatus{}, err
	}
	procIdx, err := requireColumn(cols, "processed_rows")
	if err != nil {
		return jobStatus{}, err
	}
	errIdx, err := requireColumn(cols, "error")
	if err != nil {
		return jobStatus{}, err
	}
	reasonIdx, err := requireColumn(cols, "error_reason")
	if err != nil {
		return jobStatus{}, err
	}
	rawState, ok := rowStringValue(row[stateIdx])
	if !ok {
		return jobStatus{}, errors.New("system.jobs row has a non-string state")
	}
	state, err := parseJobState(rawState)
	if err != nil {
		return jobStatus{}, err
	}
	processed, ok := rowUint64Value(row[procIdx])
	if !ok {
		return jobStatus{}, errors.New("system.jobs row has a non-UINT64 processed_rows")
	}
	errMsg, ok := optStringValue(row[errIdx])
	if !ok {
		return jobStatus{}, errors.New("system.jobs row has an invalid error value")
	}
	errReason, ok := optStringValue(row[reasonIdx])
	if !ok {
		return jobStatus{}, errors.New("system.jobs row has an invalid error_reason value")
	}
	return jobStatus{
		state:         state,
		processedRows: processed,
		errReason:     errReason,
		errMessage:    errMsg,
	}, nil
}

func requireColumn(cols []*osmiav1.Column, name string) (int, error) {
	if i := slices.IndexFunc(cols, func(c *osmiav1.Column) bool { return c.GetName() == name }); i >= 0 {
		return i, nil
	}
	return -1, fmt.Errorf("system.jobs result is missing column %q", name)
}

func rowUint64Value(v *osmiav1.Value) (uint64, bool) {
	if v == nil {
		return 0, false
	}
	uv, ok := v.GetKind().(*osmiav1.Value_Uint64Value)
	if !ok {
		return 0, false
	}
	return uv.Uint64Value, true
}

func writeJobProgress(w io.Writer, format string, jobID ids.JobID, st jobStatus) error {
	if format == formatJSON {
		b, err := json.Marshal(jobProgressEvent{
			ID:            jobID.String(),
			State:         st.state.String(),
			ProcessedRows: st.processedRows,
		})
		if err != nil {
			return err
		}
		b = append(b, '\n')
		_, err = w.Write(b)
		return err
	}
	_, err := fmt.Fprintf(w, "job %s: %s (processed_rows=%d)\n", jobID, st.state, st.processedRows)
	return err
}

func writeJobSnapshot(w io.Writer, format string, snap jobSnapshot) error {
	out := newResultWriter(format, w)
	if err := out.columns(snap.cols); err != nil {
		return err
	}
	if err := out.row(snap.row); err != nil {
		return err
	}
	return out.end()
}

func failedJobError(jobID ids.JobID, st jobStatus) error {
	reason, hasReason := st.errReason.Get()
	msg, hasMsg := st.errMessage.Get()
	switch {
	case hasReason && hasMsg:
		return fmt.Errorf("job %s ended with state FAILED (%s): %s", jobID, oneLine(reason), oneLine(msg))
	case hasReason:
		return fmt.Errorf("job %s ended with state FAILED (%s)", jobID, oneLine(reason))
	case hasMsg:
		return fmt.Errorf("job %s ended with state FAILED: %s", jobID, oneLine(msg))
	default:
		return fmt.Errorf("job %s ended with state FAILED", jobID)
	}
}

func waitPoll(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline := clock.Monotonic().Add(d)
	for {
		rem := deadline.Sub(clock.Monotonic())
		if rem <= 0 {
			return ctx.Err()
		}
		tm := clock.NewElapsedTimer(rem)
		select {
		case <-ctx.Done():
			tm.Stop()
			return ctx.Err()
		case <-tm.C():
		}
	}
}

func writeJobsHelp(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Usage: %s [flags]\n\n%s.\nWithout --tenant or --cross-tenant, lists non-tenant jobs from Meta and Global shards.\nWith --tenant, lists single-tenant jobs for that tenant (accepting --fence-token when fenced).\nWith --cross-tenant, lists jobs across Meta, Global, and all Tenant Shards.\n",
		jobsName, clidefs.CommandJobs.Description())
	if under := commandsUnder(clidefs.CommandJobs.Words()); len(under) > 0 {
		b.WriteString("\nCommands:\n")
		writeCommandRows(&b, under)
	}
	b.WriteString("\nFlags:\n")
	b.WriteString("  --cross-tenant        List jobs across all partitions (cannot be combined with --tenant or --fence-token)\n")
	b.WriteString("  --help, -h            Show this help message\n")
	writeCommonOptions(&b, clidefs.CommandJobs)
	_, err := io.WriteString(w, b.String())
	return err
}

func writeJobsWaitHelp(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Usage: %s <id> [flags]\n\n%s.\nPolls system.jobs for the non-zero UUID <id> in non-tenant scope (default) or single-tenant scope (--tenant).\nReports progress to standard error while RUNNING or PAUSED, writes the final row to standard output, and exits 0 on SUCCEEDED or 1 on FAILED, KILLED, or OBJECT_NOT_FOUND.\n\nFlags:\n",
		jobsWaitName, clidefs.CommandJobsWait.Description())
	b.WriteString("  --help, -h            Show this help message\n")
	writeCommonOptions(&b, clidefs.CommandJobsWait)
	_, err := io.WriteString(w, b.String())
	return err
}
