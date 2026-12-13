package server

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/api/go/osmia/v1/osmiav1connect"
	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/version"
)

// databaseService serves DatabaseService. A method that it does not define
// returns UNIMPLEMENTED.
type databaseService struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler
	d Deps
	// leader runs the transactions and the queries, and node the deliveries
	// and the settlements of the Consumers. Each is nil until the storage is
	// open.
	leader atomic.Pointer[queryprocessor.Processor]
	node   atomic.Pointer[node.Node]
	// conns tells the streams of Consume when the server ends them.
	conns *conns
}

func newDatabaseService(d Deps, cs *conns) *databaseService {
	return &databaseService{d: d, conns: cs}
}

// GetServerInfo returns the version of this build and the level of the
// finalized features.
func (*databaseService) GetServerInfo(context.Context, *osmiav1.GetServerInfoRequest) (*osmiav1.GetServerInfoResponse, error) {
	return &osmiav1.GetServerInfoResponse{Version: version.String(), FeatureLevel: version.FeatureLevel()}, nil
}

// ExecuteTx runs the steps of the request as one batch transaction, with
// the tenant ID of the request. A request with an idempotency key gets the
// first response of the key, with replayed, when the key has a valid record
// of the same request. A request with read_only reads one snapshot, and a
// request with dry_run runs its steps and drops their writes: neither
// commits. The response has the catalog version that the batch read or
// made final in its header.
func (s *databaseService) ExecuteTx(ctx context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	if req.GetTag() != "" {
		return nil, unbuilt("tag", "ExecuteTxRequest")
	}
	if err := refuseUncommitted(req.GetReadOnly(), req.GetDryRun(), req.GetIdempotencyKey() != "" || req.GetIdempotencyTtl() != nil, "ExecuteTxRequest"); err != nil {
		return nil, err
	}
	tn, err := requestTenant(req.GetTenant(), "ExecuteTxRequest")
	if err != nil {
		return nil, err
	}
	var res *osmiav1.ExecuteTxResponse
	key, err := batchIdempotency(req, &res)
	if err != nil {
		return nil, err
	}
	steps, err := toSteps(req.GetSteps(), "the batch has no step; a batch has at least one")
	if err != nil {
		return nil, err
	}
	l, err := s.running()
	if err != nil {
		return nil, err
	}
	ctx, err = withMinCatalogVersion(ctx)
	if err != nil {
		return nil, err
	}
	fit := func(rs []exec.Result) error {
		res = &osmiav1.ExecuteTxResponse{Results: stepResults(rs)}
		return fitResponse(res)
	}
	_, meta, err := l.ExecuteBatch(ctx, queryprocessor.Batch{Tenant: tn, Steps: steps, Fit: fit, Key: key, ReadOnly: req.GetReadOnly(), DryRun: req.GetDryRun()})
	if err != nil {
		return nil, s.failed(ctx, err)
	}
	setCatalogVersionHeader(ctx, uint64(meta.CatalogVersion))
	return res, nil
}

// refuseUncommitted returns INVALID_REQUEST when a request of the message
// message, such as ExecuteTxRequest, combines fields that do not go
// together: read_only with dry_run, and read_only or dry_run with an
// idempotency key or TTL, which keyed says. A request with read_only or
// dry_run commits nothing, so a record of a key would replay nothing.
func refuseUncommitted(readOnly, dryRun, keyed bool, message string) error {
	switch {
	case readOnly && dryRun:
		//msgcheck:allow message is the name of a message of the schema of osmia.v1
		return dberr.New(reasons.InvalidRequest, "the fields read_only and dry_run of "+message+" are both set; a read-only transaction commits nothing already, so set one of them")
	case (readOnly || dryRun) && keyed:
		field := "dry_run"
		if readOnly {
			field = "read_only"
		}
		//msgcheck:allow field and message are names of a field and of a message of the schema of osmia.v1
		return dberr.New(reasons.InvalidRequest, "the field "+field+" of "+message+" is set with an idempotency key or TTL; a transaction that commits nothing has no record to replay, so leave out idempotency_key and idempotency_ttl")
	}
	return nil
}

// ExecuteCatalogTx runs the statements of the request, which are DDL and
// statements of authentication, as one transaction of the catalog on the
// Meta Shard. A request with an idempotency key gets the first response of
// the key, with replayed, when the key has a valid record of the same
// request. A request with dry_run runs its statements on the catalog of the
// last committed state, with all their checks, and commits nothing. The
// response has in its header the catalog version that the transaction made
// final, or, for a dry run or a transaction that changed nothing, the
// catalog version of its snapshot.
func (s *databaseService) ExecuteCatalogTx(ctx context.Context, req *osmiav1.ExecuteCatalogTxRequest) (*osmiav1.ExecuteCatalogTxResponse, error) {
	if req.GetTag() != "" {
		return nil, unbuilt("tag", "ExecuteCatalogTxRequest")
	}
	if err := refuseUncommitted(false, req.GetDryRun(), req.GetIdempotencyKey() != "" || req.GetIdempotencyTtl() != nil, "ExecuteCatalogTxRequest"); err != nil {
		return nil, err
	}
	var res *osmiav1.ExecuteCatalogTxResponse
	key, err := catalogIdempotency(req, &res)
	if err != nil {
		return nil, err
	}
	steps, err := toSteps(req.GetStatements(), "the catalog transaction has no statement; it has at least one")
	if err != nil {
		return nil, err
	}
	l, err := s.running()
	if err != nil {
		return nil, err
	}
	ctx, err = withMinCatalogVersion(ctx)
	if err != nil {
		return nil, err
	}
	fit := func(rs []exec.Result) error {
		res = &osmiav1.ExecuteCatalogTxResponse{Results: stepResults(rs)}
		return fitResponse(res)
	}
	_, meta, err := l.ExecuteBatch(ctx, queryprocessor.Batch{Steps: steps, Fit: fit, Key: key, Catalog: true, DryRun: req.GetDryRun()})
	if err != nil {
		return nil, s.failed(ctx, err)
	}
	setCatalogVersionHeader(ctx, uint64(meta.CatalogVersion))
	return res, nil
}

// StartJob checks the statement of the request, START JOB [CROSS TENANT]
// <statement>, on the shard that its first keywords and the tenant ID of
// the request decide. This server runs no job, so a statement that passes
// the checks fails with UNIMPLEMENTED.
func (s *databaseService) StartJob(ctx context.Context, req *osmiav1.StartJobRequest) (*osmiav1.StartJobResponse, error) {
	switch {
	case req.GetTag() != "":
		return nil, unbuilt("tag", "StartJobRequest")
	case req.GetDryRun():
		return nil, unbuilt("dry_run", "StartJobRequest")
	}
	tn, err := requestTenantID(req.GetTenant(), "StartJobRequest")
	if err != nil {
		return nil, err
	}
	if _, _, _, err := idempotencyKey(req.GetIdempotencyKey(), req.GetIdempotencyTtl(), "StartJobRequest"); err != nil {
		return nil, err
	}
	ps, err := params(req.GetParams(), "the statement")
	if err != nil {
		return nil, err
	}
	l, err := s.running()
	if err != nil {
		return nil, err
	}
	ctx, err = withMinCatalogVersion(ctx)
	if err != nil {
		return nil, err
	}
	return nil, s.failed(ctx, l.StartJob(ctx, tn, req.GetSql(), ps))
}

// ControlJob checks the statement of the request, of the class of job
// control, for the job of the tenant ID of the request, or of no tenant.
// This server runs no job, so a statement that passes the checks fails with
// UNIMPLEMENTED.
func (s *databaseService) ControlJob(_ context.Context, req *osmiav1.ControlJobRequest) (*osmiav1.ControlJobResponse, error) {
	tn, err := requestTenantID(req.GetTenant(), "ControlJobRequest")
	if err != nil {
		return nil, err
	}
	ps, err := params(req.GetParams(), "the statement")
	if err != nil {
		return nil, err
	}
	l, err := s.running()
	if err != nil {
		return nil, err
	}
	return nil, l.ControlJob(tn, req.GetSql(), ps)
}

// Control checks the statement of the request, of the class of operational
// control. This server runs no statement of operational control, so a
// statement that passes the checks fails with UNIMPLEMENTED.
func (s *databaseService) Control(_ context.Context, req *osmiav1.ControlRequest) (*osmiav1.ControlResponse, error) {
	ps, err := params(req.GetParams(), "the statement")
	if err != nil {
		return nil, err
	}
	l, err := s.running()
	if err != nil {
		return nil, err
	}
	return nil, l.Control(req.GetSql(), ps)
}

// toSteps returns the steps sts of a request as the leader runs them, with
// the index of the step in the metadata of an error. A request with no step
// fails with INVALID_REQUEST and the message empty.
func toSteps(sts []*osmiav1.SqlStep, empty string) ([]queryprocessor.Step, error) {
	if len(sts) == 0 {
		//msgcheck:allow the callers pass constant messages
		return nil, dberr.New(reasons.InvalidRequest, empty)
	}
	steps := make([]queryprocessor.Step, len(sts))
	for i, st := range sts {
		step, err := toStep(st, fmt.Sprintf("the statement %d", i+1))
		if err != nil {
			return nil, queryprocessor.AtStep(i, err)
		}
		steps[i] = step
	}
	return steps, nil
}

// stepResults returns the results rs of the steps of a transaction as a
// response has them.
func stepResults(rs []exec.Result) []*osmiav1.StepResult {
	out := make([]*osmiav1.StepResult, len(rs))
	for i, r := range rs {
		out[i] = stepResult(r)
	}
	return out
}

// toStep returns st as the leader runs it. where names the statement in the
// messages, such as "the statement 2".
func toStep(st *osmiav1.SqlStep, where string) (queryprocessor.Step, error) {
	ps, err := params(st.GetParams(), where)
	if err != nil {
		return queryprocessor.Step{}, err
	}
	a, err := assertion(st.GetAssert(), where)
	if err != nil {
		return queryprocessor.Step{}, err
	}
	return queryprocessor.Step{
		SQL:       st.GetSql(),
		Params:    ps,
		Assert:    a,
		PageSize:  st.GetPageSize(),
		PageToken: st.GetPageToken(),
	}, nil
}

// assertion returns a, the assert of a statement, as the leader checks it.
// where names the statement in the messages. A nil a has no condition. An a
// with no condition fails with INVALID_REQUEST, as an assert has one
// condition.
func assertion(a *osmiav1.Assertion, where string) (queryprocessor.Assertion, error) {
	switch c := a.GetCondition().(type) {
	case *osmiav1.Assertion_CountEq:
		return queryprocessor.Assertion{Condition: queryprocessor.CountEq, N: c.CountEq}, nil
	case *osmiav1.Assertion_CountMin:
		return queryprocessor.Assertion{Condition: queryprocessor.CountMin, N: c.CountMin}, nil
	case *osmiav1.Assertion_CountMax:
		return queryprocessor.Assertion{Condition: queryprocessor.CountMax, N: c.CountMax}, nil
	case nil:
		if a == nil {
			return queryprocessor.Assertion{}, nil
		}
	}
	//msgcheck:allow where names the statement by its position
	return queryprocessor.Assertion{}, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the assert of %s has no condition; set one of count_eq, count_min, and count_max", where))
}

// responseMaxBytes is the limit of the size of a response message that is
// not of Query: the response of ExecuteTx, and each response of Transaction.
// It is counted in the bytes of the Protobuf encoding on every entry point.
const responseMaxBytes = 64 << 20

// fitResponse returns SIZE_LIMIT_EXCEEDED when the Protobuf encoding of the
// response message res is larger than responseMaxBytes.
func fitResponse(res proto.Message) error {
	if n := proto.Size(res); n > responseMaxBytes {
		return dberr.New(reasons.SizeLimitExceeded, fmt.Sprintf("the response message has %d bytes in Protobuf, more than the limit of %d bytes; read many rows with Query", n, responseMaxBytes),
			dberr.Field(reasons.MetadataLimit, "response"))
	}
	return nil
}

// unbuilt returns the UNIMPLEMENTED error of the field field of the message
// message of osmia.v1, whose feature the server does not build.
func unbuilt(field, message string) error {
	//msgcheck:allow the message holds the names of fields and of a message of the schema of osmia.v1
	return dberr.New(reasons.Unimplemented, "this server does not build the field "+field+" of "+message)
}

// requestTenant returns the tenant in the field tenant of a request of the
// message message, such as ExecuteTxRequest: the zero Key when the request
// omits it, or sets neither its type nor its id. It fails with
// INVALID_REQUEST when the request sets one of them alone, with
// OBJECT_NOT_FOUND when no tenant type has the name of its type, and with
// INVALID_VALUE when its id breaks the rule of tenant IDs. The server checks
// the tenant of a request here alone, and passes it on as a tenant.Key.
//
// A type without a namespace is in the namespace public. The bootstrap
// tenant type is the only tenant type.
func requestTenant(k *osmiav1.TenantKey, message string) (tenant.Key, error) {
	typ, id := k.GetType(), k.GetId()
	switch {
	case typ == "" && id == "":
		return tenant.Key{}, nil
	case typ == "":
		//msgcheck:allow the message holds the names of fields and of a message of the schema of osmia.v1
		return tenant.Key{}, dberr.New(reasons.InvalidRequest, "the field tenant of "+message+" has an id and no type; a tenant has both")
	case id == "":
		//msgcheck:allow the message holds the names of fields and of a message of the schema of osmia.v1
		return tenant.Key{}, dberr.New(reasons.InvalidRequest, "the field tenant of "+message+" has a type and no id; a tenant has both")
	}
	if !strings.Contains(typ, ".") {
		typ = "public." + typ
	}
	if typ != tenant.BootstrapTypeName {
		//msgcheck:allow the message and the metadata hold the name of a type, which the rule allows
		return tenant.Key{}, dberr.New(reasons.ObjectNotFound, "the tenant type "+typ+" does not exist",
			dberr.Field(reasons.MetadataObjectType, "TYPE"),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, typ))
	}
	return tenant.Parse(tenant.BootstrapTypeID, tenant.BootstrapTypeName, id, "the field tenant of "+message)
}

// requestTenantID returns the tenant of the tenant ID s of the bootstrap
// tenant type, in the field tenant of a request of the message message that
// gives a tenant as a string: the zero Key when s is empty. It fails with
// INVALID_VALUE when s breaks the rule of tenant IDs.
func requestTenantID(s, message string) (tenant.Key, error) {
	if s == "" {
		return tenant.Key{}, nil
	}
	return tenant.Parse(tenant.BootstrapTypeID, tenant.BootstrapTypeName, s, "the field tenant of "+message)
}

// running returns the leader. It fails with LEADER_UNAVAILABLE before the
// storage is open.
func (s *databaseService) running() (*queryprocessor.Processor, error) {
	l := s.leader.Load()
	if l == nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
	}
	return l, nil
}

// consumers returns the node, which runs the Consumers. It fails with
// LEADER_UNAVAILABLE before the storage is open.
func (s *databaseService) consumers() (*node.Node, error) {
	n := s.node.Load()
	if n == nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
	}
	return n, nil
}

// failed returns err, the failure of a transaction or a query. When err is
// a write that could not be made durable, or committed data that could not
// be read correctly, it stops the process first.
func (s *databaseService) failed(ctx context.Context, err error) error {
	if halt.Fatal(err) {
		return s.d.Halt.Stop(ctx, err)
	}
	return err
}
