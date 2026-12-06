package server

import (
	"context"
	"fmt"
	"sync/atomic"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/api/go/osmia/v1/osmiav1connect"
	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/version"
)

// databaseService serves DatabaseService. A method that it does not define
// returns UNIMPLEMENTED.
type databaseService struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler
	d Deps
	// leader runs the transactions and the queries. It is nil until the
	// storage is open.
	leader atomic.Pointer[queryprocessor.Processor]
}

func newDatabaseService(d Deps) *databaseService { return &databaseService{d: d} }

// GetServerInfo returns the version of this build and the level of the
// finalized features.
func (*databaseService) GetServerInfo(context.Context, *osmiav1.GetServerInfoRequest) (*osmiav1.GetServerInfoResponse, error) {
	return &osmiav1.GetServerInfoResponse{Version: version.String(), FeatureLevel: version.FeatureLevel()}, nil
}

// ExecuteTx runs the statements of the request as one batch transaction,
// with the tenant ID of the request. A request with an idempotency key gets
// the first response of the key, with replayed, when the key has a valid
// record of the same request.
func (s *databaseService) ExecuteTx(ctx context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	if err := refuseUnbuiltTxFields(req); err != nil {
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
	if len(req.GetStatements()) == 0 && len(req.GetAppends()) == 0 {
		return nil, dberr.New(reasons.InvalidRequest, "the batch has no statement, no append, no emit, and no settlement; a batch has at least one")
	}
	steps := make([]queryprocessor.Step, len(req.GetStatements()))
	for i, st := range req.GetStatements() {
		step, err := toStep(st, fmt.Sprintf("the statement %d", i+1))
		if err != nil {
			return nil, queryprocessor.AtStep(i, err)
		}
		steps[i] = step
	}
	appends, err := toAppends(req.GetAppends())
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
	fit := func(results []exec.Result, appended []uint64) error {
		res = &osmiav1.ExecuteTxResponse{Results: make([]*osmiav1.StepResult, len(results))}
		for i, r := range results {
			res.Results[i] = stepResult(r)
		}
		for _, n := range appended {
			res.Appends = append(res.Appends, &osmiav1.AppendResult{Count: n})
		}
		return fitResponse(res)
	}
	_, meta, err := l.ExecuteTxMeta(ctx, tn, steps, appends, fit, key)
	if err != nil {
		return nil, s.failed(ctx, err)
	}
	if meta.DDL {
		setCatalogVersionHeader(ctx, uint64(meta.CatalogVersion))
	}
	return res, nil
}

// toAppends returns the structured AppendBatches batches as the leader runs
// them. A value that is not valid fails with the index of its batch and of
// its row in the metadata.
func toAppends(batches []*osmiav1.AppendBatch) ([]queryprocessor.Append, error) {
	out := make([]queryprocessor.Append, len(batches))
	for i, b := range batches {
		a := queryprocessor.Append{Table: b.GetTable(), Columns: b.GetColumns(), Rows: make([][]types.Value, len(b.GetRows()))}
		for j, row := range b.GetRows() {
			values, err := rowValues(row.GetValues(), fmt.Sprintf("the row %d of the append %d", j+1, i+1))
			if err != nil {
				return nil, queryprocessor.AtAppend(i, j, err)
			}
			a.Rows[j] = values
		}
		out[i] = a
	}
	return out, nil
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

// refuseUnbuiltTxFields returns UNIMPLEMENTED when the request sets a field
// whose feature the server does not build.
func refuseUnbuiltTxFields(req *osmiav1.ExecuteTxRequest) error {
	var field string
	switch {
	case len(req.GetEmits()) > 0:
		field = "emits"
	case len(req.GetSettlements()) > 0:
		field = "settlements"
	case req.GetTag() != "":
		field = "tag"
	default:
		return nil
	}
	return unbuilt(field, "ExecuteTxRequest")
}

// unbuilt returns the UNIMPLEMENTED error of the field field of the message
// message of osmia.v1, whose feature the server does not build.
func unbuilt(field, message string) error {
	//msgcheck:allow the message holds the names of fields and of a message of the schema of osmia.v1
	return dberr.New(reasons.Unimplemented, "this server does not build the field "+field+" of "+message)
}

// requestTenant returns the tenant ID in the field tenant of a request of
// the message message, such as ExecuteTxRequest: the zero ID when the
// request omits it. It fails with INVALID_VALUE when the value breaks the
// rule of tenant IDs. The server checks the tenant ID of a request here
// alone, and passes it on as a tenant.ID.
func requestTenant(s, message string) (tenant.ID, error) {
	if s == "" {
		return tenant.ID{}, nil
	}
	return tenant.Parse(s, "the field tenant of "+message)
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

// failed returns err, the failure of a transaction or a query. When err is
// a write that could not be made durable, or committed data that could not
// be read correctly, it stops the process first.
func (s *databaseService) failed(ctx context.Context, err error) error {
	if halt.Fatal(err) {
		return s.d.Halt.Stop(ctx, err)
	}
	return err
}
