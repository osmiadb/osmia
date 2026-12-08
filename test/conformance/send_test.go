package conformance

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/api/go/osmia/v1/osmiav1connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
)

// errNoSendMode is the failure of a transaction that a scenario sends
// although it declares no send mode.
var errNoSendMode = errors.New("the scenario sends a transaction, and declares no send mode: declare eachSendMode, or batchOnly with the reason")

// send sends req as one transaction in the send mode of c, and returns the
// response, or the error of the transaction. In both modes, the response
// has the result of each statement, the emits, and replayed, and an error at
// a statement has the index of the statement in stepIndex, as a batch has.
// An error that is not of the RPC protocol says that the request cannot be
// sent in the mode of c.
func (c *client) send(ctx context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	switch c.mode {
	case sendBatch:
		return c.db.ExecuteTx(ctx, req)
	case sendInteractive:
		return c.sendInteractive(ctx, req)
	}
	return nil, errNoSendMode
}

// sendInteractive sends req as an interactive transaction: on one stream of
// Transaction, BeginTx with the fields of req that it has, one SqlStep for
// each statement, and CommitTx. It reads the answer to each message before it
// sends the next, as an application does that decides each statement after
// the result of the one before. It adds stepIndex to the error of a
// statement, because the client knows which statement it sent. An
// interactive transaction has no appends, no emits, and no settlements of
// the request, so sendInteractive refuses a request that has them.
func (c *client) sendInteractive(ctx context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	return c.sendInteractiveHeld(ctx, req, nil)
}

// sendInteractiveHeld sends req as an interactive transaction and, when
// between is non-nil, calls between after all statements have executed and
// before sending CommitTx.
func (c *client) sendInteractiveHeld(ctx context.Context, req *osmiav1.ExecuteTxRequest, between func()) (res *osmiav1.ExecuteTxResponse, err error) {
	if len(req.GetAppends()) > 0 || len(req.GetEmits()) > 0 || len(req.GetSettlements()) > 0 {
		return nil, errors.New("an interactive transaction cannot send the appends, the emits, and the settlements of a batch: declare the scenario BatchOnly with the reason")
	}
	stream, err := c.db.Transaction(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		if cerr := stream.Close(); cerr != nil && err == nil {
			res, err = nil, fmt.Errorf("close the stream of Transaction: %w", cerr)
		}
	}()
	answer, err := exchange(stream, beginMessage(&osmiav1.BeginTx{
		Tenant:         req.GetTenant(),
		IdempotencyKey: req.GetIdempotencyKey(),
		IdempotencyTtl: req.GetIdempotencyTtl(),
		Tag:            req.GetTag(),
	}))
	if err != nil {
		return nil, err
	}
	if committed := answer.GetCommitted(); committed != nil {
		// The key of the transaction is recorded: the server ends the stream
		// with the recorded commit, and runs no statement.
		return &osmiav1.ExecuteTxResponse{Emits: committed.GetEmits(), Replayed: committed.GetReplayed()}, endsWithNoError(stream)
	}
	if answer.GetBegun() == nil {
		return nil, fmt.Errorf("the answer to BeginTx is %v, want begun", answer)
	}
	res = &osmiav1.ExecuteTxResponse{Results: make([]*osmiav1.StepResult, len(req.GetStatements()))}
	for i, st := range req.GetStatements() {
		answer, err := exchange(stream, executeMessage(st))
		if err != nil {
			return nil, atStep(i, err)
		}
		if res.Results[i] = answer.GetStep(); res.Results[i] == nil {
			return nil, fmt.Errorf("the answer to the statement %d is %v, want its result", i, answer)
		}
	}
	if between != nil {
		between()
	}
	answer, err = exchange(stream, commitMessage)
	if err != nil {
		return nil, err
	}
	committed := answer.GetCommitted()
	if committed == nil {
		return nil, fmt.Errorf("the answer to CommitTx is %v, want committed", answer)
	}
	res.Emits, res.Replayed = committed.GetEmits(), committed.GetReplayed()
	return res, endsWithNoError(stream)
}

// exchange sends msg on stream, and returns the answer. It returns the error
// that ended the stream, or an error that is not of the RPC protocol when the
// stream ended with no answer.
func exchange(stream osmiav1connect.DatabaseServiceTransactionClientStream, msg *osmiav1.TransactionRequest) (*osmiav1.TransactionResponse, error) {
	// When the server ended the stream, Send returns io.EOF, and Receive
	// returns the error that ended it.
	if err := stream.Send(msg); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("send %v: %w", msg, err)
	}
	answer, err := stream.Receive()
	if errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("the stream ended with no error and no answer to %v", msg)
	}
	return answer, err
}

// endsWithNoError returns nil when the stream ends with no error and no
// other answer.
func endsWithNoError(stream osmiav1connect.DatabaseServiceTransactionClientStream) error {
	answer, err := stream.Receive()
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("the stream ended with %w after committed, want no error", err)
	}
	return fmt.Errorf("the stream gave %v after committed, want its end", answer)
}

// atStep returns err, the error of the statement at index step, with the
// index in the metadata stepIndex. It does so for an error with a reason
// other than INTERNAL, as a batch does, and returns any other error as it
// is.
func atStep(step int, err error) error {
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		return err
	}
	out := connect.NewError(ce.Code(), ce.Message())
	indexed := false
	for _, d := range ce.Details() {
		m, derr := connectproto.UnmarshalErrorDetail(d)
		if info, ok := m.(*errdetails.ErrorInfo); derr == nil && ok && info.GetReason() != "" && info.GetReason() != "INTERNAL" {
			md := maps.Clone(info.GetMetadata())
			if md == nil {
				md = map[string]string{}
			}
			md["stepIndex"] = strconv.Itoa(step)
			nd, nerr := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: info.GetReason(), Domain: info.GetDomain(), Metadata: md})
			if nerr != nil {
				return fmt.Errorf("add stepIndex to %w: %w", err, nerr)
			}
			d, indexed = nd, true
		}
		out = out.WithDetail(d)
	}
	if !indexed {
		return err
	}
	return out
}

// The client of a scenario sends a transaction in the send mode of its
// combination: the metrics count the commit of the kind of that mode, and
// none of the other kind. In both modes, an error at a statement has the
// index of the statement in stepIndex.
func TestTheClientSendsATransactionInItsSendMode(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("interactive send mode requires bidirectional streaming over gRPC"),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO t (id) VALUES (1)"))
			batches, interactives := batchTxCounts(t, s).commits, interactiveCount(t, s, "osmia_tx_commits_total")
			want := map[sendMode][2]float64{sendBatch: {2, 0}, sendInteractive: {1, 1}}[c.sendMode]
			if batches != want[0] || interactives != want[1] {
				t.Errorf("in the mode %s, the metrics count %v commits of BATCH_TX and %v of INTERACTIVE_TX, want %v and %v", c.sendMode, batches, interactives, want[0], want[1])
			}
			cl.fails(t, failure{connect.CodeFailedPrecondition, "ASSERTION_FAILED", nil},
				sqlStep("INSERT INTO t (id) VALUES (2)"), &osmiav1.SqlStep{Sql: "SELECT * FROM t", Assert: countEq(1)})
		},
	})
}
