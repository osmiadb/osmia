package server

import (
	"context"
	"fmt"
	"sync/atomic"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/api/go/osmia/v1/osmiav1connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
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

// ExecuteTx runs the statements, then the structured appends, then the
// structured emits, and then the structured settlements of the request as
// one batch transaction, with the tenant ID of the request. A request with
// an idempotency key gets the first response of the key, with replayed,
// when the key has a valid record of the same request.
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
	if len(req.GetStatements()) == 0 && len(req.GetAppends()) == 0 && len(req.GetEmits()) == 0 && len(req.GetSettlements()) == 0 {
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
	emits := make([]queryprocessor.Emit, len(req.GetEmits()))
	for i, e := range req.GetEmits() {
		emit, err := toEmit(e)
		if err != nil {
			return nil, queryprocessor.AtEmit(i, err)
		}
		emits[i] = emit
	}
	settlements := make([]exec.Settlement, len(req.GetSettlements()))
	for i, st := range req.GetSettlements() {
		settlement, err := toSettlement(st)
		if err != nil {
			return nil, queryprocessor.AtSettlement(i, err)
		}
		settlements[i] = settlement
	}
	l, err := s.running()
	if err != nil {
		return nil, err
	}
	ctx, err = withMinCatalogVersion(ctx)
	if err != nil {
		return nil, err
	}
	fit := func(r queryprocessor.BatchResult) error {
		res = &osmiav1.ExecuteTxResponse{Results: make([]*osmiav1.StepResult, len(r.Steps)), Emits: emitResults(r.Emits)}
		for i, step := range r.Steps {
			res.Results[i] = stepResult(step)
		}
		for _, n := range r.Appends {
			res.Appends = append(res.Appends, &osmiav1.AppendResult{Count: n})
		}
		return fitResponse(res)
	}
	_, meta, err := l.ExecuteBatch(ctx, queryprocessor.Batch{Tenant: tn, Steps: steps, Appends: appends, Emits: emits, Settlements: settlements, Fit: fit, Key: key})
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

// toEmit returns e, a structured Emit, as the leader runs it. The headers
// are in no order: the leader puts them in the order of their names. A name
// without a visibility fails with INVALID_REQUEST. on_conflict has an effect
// only with a name. visible_at takes a TIMESTAMP, cut to whole microseconds
// toward the past, and visible_after an INTERVAL, as the values of the
// parameters of a statement do.
func toEmit(e *osmiav1.EmitMutation) (queryprocessor.Emit, error) {
	out := queryprocessor.Emit{
		Stream:      e.GetStream(),
		Type:        e.GetType(),
		OrderingKey: e.GetOrderingKey(),
		Payload:     e.GetPayload(),
		Name:        e.GetName(),
	}
	switch v := e.GetVisibility().(type) {
	case *osmiav1.EmitMutation_VisibleAt:
		at, err := timeval.TimestampFromUnix(v.VisibleAt.GetSeconds(), v.VisibleAt.GetNanos())
		if err != nil {
			return queryprocessor.Emit{}, err
		}
		out.Visibility = exec.Visibility{Kind: bind.VisibleAt, At: at}
	case *osmiav1.EmitMutation_VisibleAfter:
		after, err := interval(v.VisibleAfter)
		if err != nil {
			return queryprocessor.Emit{}, err
		}
		out.Visibility = exec.Visibility{Kind: bind.VisibleAfter, After: after}
	case nil:
		if e.GetName() != "" {
			return queryprocessor.Emit{}, dberr.New(reasons.InvalidRequest, "the field name of EmitMutation has a value, and the field visibility has none; a name needs a visibility")
		}
	}
	out.Visibility.IgnoreConflict = e.GetOnConflict() == osmiav1.EmitMutation_ON_CONFLICT_IGNORE
	for name, value := range e.GetHeaders() {
		out.Headers = append(out.Headers, logentry.StreamHeader{Name: name, Value: value})
	}
	return out, nil
}

// toSettlement returns s, a structured Settlement, as the leader runs it. A
// Settlement that sets no action fails with INVALID_REQUEST. The delay of a
// NAK takes an INTERVAL, as the parameter of DELAY does, and an empty
// reason is no reason, as in Settle.
func toSettlement(s *osmiav1.Settlement) (exec.Settlement, error) {
	out := exec.Settlement{Receipt: s.GetReceipt()}
	switch a := s.GetAction().(type) {
	case *osmiav1.Settlement_Ack:
		out.Action = statements.Ack
	case *osmiav1.Settlement_Nak:
		out.Action = statements.Nak
		out.HasReason, out.Reason = a.Nak.GetReason() != "", a.Nak.GetReason()
		if d := a.Nak.GetDelay(); d != nil {
			delay, err := interval(d)
			if err != nil {
				return exec.Settlement{}, err
			}
			out.HasDelay, out.Delay = true, delay
		}
	case *osmiav1.Settlement_Term:
		out.Action = statements.Term
		out.HasReason, out.Reason = a.Term.GetReason() != "", a.Term.GetReason()
	case *osmiav1.Settlement_Cancel:
		out.Action = statements.Cancel
	case nil:
		return exec.Settlement{}, dberr.New(reasons.InvalidRequest, "the settlement sets none of ack, nak, term, and cancel; set one")
	}
	return out, nil
}

// emitResults returns the events rs of the structured emits of a batch, or
// of the statements of an interactive transaction, as a response has them.
func emitResults(rs []queryprocessor.EmitResult) []*osmiav1.EmitResult {
	if len(rs) == 0 {
		return nil
	}
	out := make([]*osmiav1.EmitResult, len(rs))
	for i, r := range rs {
		if r.Ignored {
			out[i] = &osmiav1.EmitResult{Ignored: true}
			continue
		}
		out[i] = &osmiav1.EmitResult{
			EventId:   r.EventID.String(),
			Seq:       r.Seq,
			EmittedAt: timestamppb.New(r.EmittedAt),
			VisibleAt: timestamppb.New(r.VisibleAt),
			Receipt:   r.Receipt,
		}
	}
	return out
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
	if req.GetTag() != "" {
		return unbuilt("tag", "ExecuteTxRequest")
	}
	return nil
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
